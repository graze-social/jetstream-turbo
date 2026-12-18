import asyncio
import json
import logging
import random
import time
from collections import OrderedDict
from typing import Optional, Sequence

import websockets
import websockets.exceptions

logger = logging.getLogger(__name__)


class IdleTimeout(Exception):
    """The connection stayed open but delivered nothing for `idle_timeout` seconds."""


def reconnect_reason(ex: BaseException) -> str:
    """Why a connection ended, for the log line."""

    if isinstance(ex, IdleTimeout):
        return "idle"
    if isinstance(ex, websockets.exceptions.ConnectionClosedOK):
        return "closed_ok"
    if isinstance(ex, websockets.exceptions.ConnectionClosedError):
        return "closed_error"
    # A 503/429 from the host (InvalidStatus, InvalidStatusCode) and InvalidMessage subclass this.
    if isinstance(ex, websockets.exceptions.InvalidHandshake):
        return "handshake"
    # Before OSError: TimeoutError is a subclass of it.
    if isinstance(ex, TimeoutError):
        return "timeout"
    if isinstance(ex, OSError):
        return "os_error"
    return "other"


def backoff_delay(attempt: int, base: float = 0.5, cap: float = 30.0) -> float:
    """
    Exponential backoff with jitter for the `attempt`th consecutive failure (1-based): the
    ceiling doubles from `base` up to `cap`, and the delay is drawn from the top half of it so
    that reconnecting clients do not stampede a recovering host in lockstep.
    """

    ceiling = min(cap, base * (2 ** max(0, attempt - 1)))
    return random.uniform(ceiling / 2, ceiling)


def event_key(message: dict) -> Optional[tuple]:
    """
    What makes a commit event the same event on every jetstream host: the repo, the commit's
    `rev`, and the record it touched. None for anything that is not a commit (identity and
    account events), which is never treated as a repeat.
    """

    commit = message.get("commit")
    if not isinstance(commit, dict):
        return None
    did, rev, rkey = message.get("did"), commit.get("rev"), commit.get("rkey")
    if not (did and rev and rkey):
        return None
    return (did, rev, commit.get("collection"), rkey, commit.get("operation"))


class JetstreamClient:
    """
    Subscribes to a Bluesky jetstream (firehose) and yields parsed messages.

    The stream never ends on its own. Every way a connection can fail -- a refused handshake,
    a socket error, a clean close, a host that goes silent -- reconnects, with backoff, to the
    next host in `endpoints`, resuming from the last `time_us` seen minus `resume_margin_us`.

    Before this, any of those ended `run_stream`, the process exited 1, and the restart
    subscribed at the live tail: everything posted while the socket was stalled was lost for
    every feed (20 exits in the 8 days to 2026-12-18, 20-45 s of the firehose each).

    The margin exists because jetstream hosts do not stamp `time_us` from one shared clock, so
    resuming on another host from the exact cursor could skip events. Events read twice
    because of it are dropped here (`event_key`), so a reconnect is invisible downstream. A
    restarted process has no memory of what it yielded, and repeats its margin once.
    """

    def __init__(
        self,
        endpoints: Sequence[str] | str,
        wanted_collections: str = "app.bsky.feed.post",
        *,
        cursor: Optional[int] = None,
        resume_margin_us: int = 2_000_000,
        max_backoff: float = 30.0,
        idle_timeout: Optional[float] = 15.0,
        dedup_window: int = 50_000,
    ):
        self.endpoints = [endpoints] if isinstance(endpoints, str) else list(endpoints)
        if not self.endpoints:
            raise ValueError("JetstreamClient needs at least one endpoint.")
        self.wanted_collections = wanted_collections
        self.resume_margin_us = resume_margin_us
        self.max_backoff = max_backoff
        self.idle_timeout = idle_timeout
        self.dedup_window = dedup_window

        # The newest `time_us` read off the socket, or the persisted cursor to start from.
        self.cursor = cursor

        # Keys of the events most recently yielded, and the `time_us` up to which a resumed
        # connection may be re-sending them. Past that mark nothing is checked.
        self._recent: "OrderedDict[tuple, None]" = OrderedDict()
        self._replay_until: Optional[int] = None

        self.reconnects = 0
        self.repeats_skipped = 0

        self._host_index = random.randrange(len(self.endpoints))
        self._sleep = asyncio.sleep  # Swapped out by tests.

    @property
    def endpoint(self) -> str:
        return self.endpoints[self._host_index]

    def jetstream_url(self, time_us: Optional[int] = None):
        url = f"wss://{self.endpoint}/subscribe?wantedCollections={self.wanted_collections}"
        if time_us:
            url += f"&cursor={time_us}"
        return url

    def resume_cursor(self) -> Optional[int]:
        """The cursor to (re)connect with: the last one seen, less the safety margin."""

        if self.cursor is None:
            return None
        return max(self.cursor - self.resume_margin_us, 0) or None

    def _connect(self, url: str):
        # No library keepalive while the idle timeout is on. A paced catch-up reads slower than
        # the host sends, so the pong to our ping queues behind megabytes of events and the
        # library closes a healthy connection ("keepalive ping timeout", 3 times in a 4-minute
        # replay). A post firehose that says nothing for `idle_timeout` is the better signal,
        # and the only one we need. With the idle timeout off, keep the library's check.
        if self.idle_timeout is None:
            return websockets.connect(url)
        return websockets.connect(url, ping_interval=None)

    async def _recv(self, ws):
        if self.idle_timeout is None:
            return await ws.recv()
        try:
            async with asyncio.timeout(self.idle_timeout):
                return await ws.recv()
        except TimeoutError as ex:
            raise IdleTimeout(f"no message in {self.idle_timeout:.0f}s") from ex

    def _is_repeat(self, message: dict, time_us: Optional[int]) -> bool:
        """
        True for a commit this process already yielded, re-sent inside the margin of a resume.
        Every commit yielded is remembered, up to `dedup_window` of them.
        """

        key = event_key(message)
        if key is None:
            return False

        if self._replay_until is not None:
            if time_us is None or time_us > self._replay_until:
                self._replay_until = None  # Past anything the last connection can have sent.
            elif key in self._recent:
                return True

        self._recent[key] = None
        if len(self._recent) > self.dedup_window:
            self._recent.popitem(last=False)
        return False

    async def run_stream(self):
        """Yield jetstream messages forever, reconnecting as needed."""

        failures = 0

        while True:
            url = self.jetstream_url(self.resume_cursor())
            received = False
            try:
                async with self._connect(url) as ws:
                    logger.info("Connected to jetstream: %s", url)
                    while True:
                        raw = await self._recv(ws)
                        try:
                            message = json.loads(raw)
                        except (json.JSONDecodeError, TypeError):
                            continue
                        if not isinstance(message, dict):
                            continue
                        try:
                            time_us = int(message.get("time_us"))
                        except (TypeError, ValueError):
                            time_us = None
                        if time_us is not None:
                            self.cursor = time_us
                        if not received:
                            received = True
                            if time_us is not None and self.reconnects:
                                logger.info(
                                    "Jetstream resumed %.1fs behind the live tail.",
                                    max(0.0, time.time() - time_us / 1_000_000),
                                )
                        if self._is_repeat(message, time_us):
                            self.repeats_skipped += 1
                            continue
                        yield message
            except Exception as ex:  # pylint: disable=broad-exception-caught
                # Not CancelledError or GeneratorExit: those are BaseExceptions and still stop us.
                reason = reconnect_reason(ex)
                self.reconnects += 1

                # Whatever the next connection sends up to here (plus the margin, for a host
                # whose clock runs ahead of this one's) may be something already yielded.
                if self.cursor is not None:
                    mark = self.cursor + self.resume_margin_us
                    if self._replay_until is None or mark > self._replay_until:
                        self._replay_until = mark

                # A connection that delivered anything was healthy; start the backoff over.
                failures = 1 if received else failures + 1
                delay = backoff_delay(failures, base=0.5, cap=self.max_backoff)
                self._host_index = (self._host_index + 1) % len(self.endpoints)

                logger.warning(
                    "Jetstream connection ended (%s: %r); reconnecting to %s in %.1fs from cursor %s "
                    "(%d consecutive failures, %d reconnects, %d repeats skipped so far).",
                    reason, ex, self.endpoint, delay, self.resume_cursor(), failures,
                    self.reconnects, self.repeats_skipped,
                    exc_info=reason == "other",
                )
                await self._sleep(delay)
