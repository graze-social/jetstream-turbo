import json
import os
import random
import asyncio
import logging
import time
from typing import AsyncGenerator, List, Optional, Sequence, Set

from social.graze.jetstream_turbo.app.client import JetstreamClient
from social.graze.jetstream_turbo.app.cursor import CursorStore, CursorTracker, record_time_us
from social.graze.jetstream_turbo.app.hydration import Hydration
from social.graze.jetstream_turbo.app.egress import Egress
from social.graze.jetstream_turbo.app.config import Settings
from social.graze.jetstream_turbo.app.bluesky_api import BlueskyAPI, log_stats

logger = logging.getLogger(__name__)

_STATS_TASK: Optional[asyncio.Task] = None

BATCH_SIZE = 10  # Number of records per hydration batch
HYDRATION_ATTEMPTS = 3


class _NoLookups:
    """
    A stand-in BlueskyAPI whose every lookup comes back empty. Passing it to `hydrate_bulk`
    builds exactly the envelope a fully-failed hydration would have produced (cached profiles
    and posts still apply), through prod's own assembly code rather than a copy of it.
    """

    async def get_user_data_for_dids(self, dids):
        return {}

    async def hydrate_records_for_uris(self, uris):
        return {}


class _StreamOnlyEgress(Egress):
    """
    Audit mode: push to a separate Redis stream only. No SQLite file, no S3 upload, and the
    production stream is never touched, so a second deployment can run beside the real one.
    """

    async def store_records(self, enriched_records):
        await self.push_batch_to_stream(enriched_records)


class TurboCharger:
    """
    Coordinates parallel hydration of jetstream data in bulk (100 records at a time)
    and yields enriched records as they arrive.
    """

    def __init__(
        self,
        storage_instance: Egress,
        endpoint: Sequence[str] | str,
        *,
        modulo: int = None,
        shard: int = None,
        settings: Optional[Settings] = None,
        start_cursor: Optional[int] = None,
        cursor_store: Optional[CursorStore] = None,
    ):
        if settings is None:
            settings = Settings()  # type: ignore

        self.endpoint = endpoint
        self.modulo = modulo
        self.shard = shard

        # Every host, not one picked at startup: the client moves to the next when a
        # connection fails, and resumes there from the last `time_us` it read.
        self.client = JetstreamClient(
            endpoint,
            cursor=start_cursor,
            resume_margin_us=int(settings.cursor_resume_margin_seconds * 1_000_000),
            max_backoff=settings.reconnect_max_backoff_seconds,
            idle_timeout=settings.jetstream_idle_timeout_seconds or None,
        )
        self.buffer = []
        self.semaphore = asyncio.Semaphore(100)
        self.storage = storage_instance
        self.egress_attempts = max(1, settings.egress_attempts)

        # Batches hydrate concurrently and are never awaited. Hold each task so it cannot be
        # garbage-collected mid-flight, and track what each one covers so the cursor we
        # persist never passes a record that has not been egressed.
        self._in_flight: Set[asyncio.Task] = set()
        self.cursor_tracker = CursorTracker(hold_us=int(settings.cursor_hold_seconds * 1_000_000))
        self.cursor_store = cursor_store
        self.cursor_flush_interval = settings.cursor_flush_interval_seconds
        self._saved_cursor: Optional[int] = None

        self.catchup_lag = settings.catchup_lag_seconds
        self.catchup_speed = settings.catchup_speed
        self._catchup: Optional[list] = None  # [wall clock, time_us, events] where catch-up began
        self._sleep = asyncio.sleep  # Swapped out by tests.

    async def load_clients(self):
        # One unauthenticated client against the public AppView; no account sessions.
        self.bluesky_clients = [BlueskyAPI.public()]

    async def run(self) -> AsyncGenerator[List[dict], None]:
        """
        Reads raw messages from the jetstream, buffers them in groups of 100,
        hydrates them in parallel, and yields the enriched records.
        """
        persister = asyncio.create_task(self._persist_cursor_forever())
        try:
            async for record in self.client.run_stream():
                await self._pace(record)
                if (not self.modulo and not self.shard) or (
                    record.get("time_us") % self.modulo == self.shard
                ):
                    self.buffer.append(record)
                if len(self.buffer) >= BATCH_SIZE:
                    await self._process_batch()

            # Process any leftover records if the stream ends
            if self.buffer:
                await self._process_batch()
        finally:
            # Also the way out on SIGTERM: leave the cursor at the oldest record still in
            # flight, so the next process replays whatever this one did not finish.
            persister.cancel()
            await self.flush_cursor()

    async def _pace(self, record: dict):
        """
        Hold a replayed backlog to `catchup_speed` times real time.

        After a resume, jetstream sends everything since the cursor as fast as the socket
        takes it. Unpaced, a 45 s gap is ~2,500 posts in a couple of seconds: enough to get the
        unauthenticated AppView to throttle hydration (those posts would then go out
        unhydrated) and to back up the matchers behind it. The pace is in stream time, not
        events per second, so it keeps its meaning as the firehose grows.
        """
        if not self.catchup_speed:
            return
        time_us = record_time_us(record)
        if time_us is None:
            return

        now = time.time()
        lag = now - time_us / 1_000_000
        if lag <= self.catchup_lag:
            if self._catchup is not None:
                started, _, events = self._catchup
                self._catchup = None
                logger.info(
                    "Caught up with the live tail: %d events replayed in %.0fs.",
                    events, now - started,
                )
            return

        if self._catchup is None:
            logger.warning(
                "Jetstream is %.0fs behind the clock; catching up at up to %.1fx real time.",
                lag, self.catchup_speed,
            )
            self._catchup = [now, time_us, 0]
        started, first_us, _ = self._catchup
        self._catchup[2] += 1

        due = started + (time_us - first_us) / 1_000_000 / self.catchup_speed
        if due > now:
            await self._sleep(due - now)

    async def _process_batch(self):
        """
        Processes a batch of up to 100 records by hydrating them in bulk.
        """
        batch = self.buffer[:BATCH_SIZE]
        self.buffer = self.buffer[BATCH_SIZE:]

        await self.semaphore.acquire()
        token = self.cursor_tracker.begin(batch)
        task = asyncio.create_task(self._hydrate_and_release(batch, self.semaphore, token))
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)

    async def _hydrate_and_release(
        self, records: List[dict], semaphore: asyncio.Semaphore, token: Optional[int] = None
    ):
        """
        Hydrates a batch of records and emits the enriched data.

        🔴 NOTHING MAY ESCAPE THIS TASK. It runs fire-and-forget (`create_task`, never awaited), so an
        exception here used to vanish as "Task exception was never retrieved" and take the whole
        batch with it -- every appview 502 silently dropped 8-10 posts for every feed
        (~0.1-0.2% of all posts, measured 2026-11-01).
        """
        try:
            enriched = await self._hydrate(records)
            await self._egress(enriched)
        except Exception as ex:  # pylint: disable=broad-exception-caught
            # Hold the cursor at this batch, so a restart in the next couple of minutes
            # replays it instead of skipping it.
            self.cursor_tracker.fail(token)
            logger.error(
                "Batch of %d records was NOT egressed; holding the cursor at or before %s: %r",
                len(records), self.cursor_tracker.low_water(), ex, exc_info=True,
            )
        else:
            self.cursor_tracker.finish(token)
        finally:
            semaphore.release()

    async def _egress(self, enriched: List[dict]):
        """
        Store a hydrated batch. If that fails, retry the part feeds depend on -- the push to
        the Redis stream -- rather than the whole store: a second `store_records` would write
        the batch to the SQLite archive twice, and a failure in that archive (a full disk)
        should not keep the batch off the stream at all, which it used to.
        """
        try:
            await self.storage.store_records(enriched)
            return
        except Exception as ex:  # pylint: disable=broad-exception-caught
            if self.egress_attempts <= 1:
                raise
            logger.warning(
                "Egress failed for a batch of %d records (%r); retrying the stream push.",
                len(enriched), ex,
            )

        for attempt in range(2, self.egress_attempts + 1):
            await asyncio.sleep(min(5.0, 0.5 * 2 ** (attempt - 2)) * (0.5 + random.random()))
            try:
                await self.storage.push_batch_to_stream(enriched)
                return
            except Exception as ex:  # pylint: disable=broad-exception-caught
                if attempt == self.egress_attempts:
                    raise
                logger.warning(
                    "Stream push failed for a batch of %d records (%r); attempt %d of %d.",
                    len(enriched), ex, attempt, self.egress_attempts,
                )

    async def _hydrate(self, records: List[dict]) -> List[dict]:
        """
        Hydrate with retries. If every attempt fails, the records still go out unhydrated: a post
        missing its hydrated metadata is still matchable on its text and author, and a dropped
        post is not. Same policy as main (#13).
        """
        for attempt in range(1, HYDRATION_ATTEMPTS + 1):
            try:
                return await Hydration.hydrate_bulk(records, self.bluesky_clients)
            except Exception as ex:  # pylint: disable=broad-exception-caught
                if attempt == HYDRATION_ATTEMPTS:
                    logger.error(
                        "Hydration failed %d times for a batch of %d records; egressing them "
                        "unhydrated: %r", attempt, len(records), ex,
                    )
                    break
                delay = min(5.0, 0.5 * 2 ** (attempt - 1)) * (0.5 + random.random())
                logger.warning(
                    "Hydration failed for a batch of %d records (%r); retry %d in %.1fs.",
                    len(records), ex, attempt, delay,
                )
                await asyncio.sleep(delay)
        return await Hydration.hydrate_bulk(records, [_NoLookups()])

    async def flush_cursor(self):
        """Persist the low-water cursor if it has moved."""

        cursor = self.cursor_tracker.low_water()
        if cursor is None or self.cursor_store is None or cursor == self._saved_cursor:
            return
        if await self.cursor_store.save(cursor):
            self._saved_cursor = cursor

    async def _persist_cursor_forever(self):
        ticks = 0
        while True:
            await asyncio.sleep(self.cursor_flush_interval)
            try:
                await self.flush_cursor()
            except Exception as ex:  # pylint: disable=broad-exception-caught
                logger.warning("Failed to flush the jetstream cursor: %r", ex)

            # This image has no metrics endpoint; once a minute, say where ingest stands.
            ticks += 1
            if ticks * self.cursor_flush_interval >= 60:
                ticks = 0
                cursor = self.cursor_tracker.low_water()
                logger.info(
                    "ingest: cursor %s (%s behind), %d batches in flight, %d reconnects, "
                    "%d repeats skipped",
                    cursor,
                    "unknown" if cursor is None else f"{max(0.0, time.time() - cursor / 1e6):.1f}s",
                    self.cursor_tracker.in_flight, self.client.reconnects,
                    self.client.repeats_skipped,
                )


async def start_turbo_charger(
    settings: Optional[Settings] = None,
    *,
    modulo: int = None,
    shard: int = None,
):
    """
    Starts the TurboCharger with configured settings.
    """
    if settings is None:
        settings = Settings()  # type: ignore

    audit_stream = os.getenv("AUDIT_STREAM_NAME")
    if audit_stream:
        if audit_stream == settings.stream_name:
            raise RuntimeError("AUDIT_STREAM_NAME must differ from STREAM_NAME")
        logger.info("Audit mode: egress to Redis stream %s only (no SQLite, no S3)", audit_stream)
        storage_instance = _StreamOnlyEgress(
            db_dir=settings.db_dir,
            stream_name=audit_stream,
            trim_maxlen=int(os.getenv("AUDIT_STREAM_MAXLEN", "20000")),
        )
    else:
        storage_instance = Egress(
            db_dir=settings.db_dir,
            s3_bucket=settings.s3_bucket,
            s3_region=settings.s3_region,
            stream_name=settings.stream_name,
        )

    global _STATS_TASK
    _STATS_TASK = asyncio.create_task(log_stats())  # held so it is not garbage-collected

    cursor_store: Optional[CursorStore] = None
    start_cursor: Optional[int] = None
    cursor_url = settings.cursor_redis_url or os.getenv("REDIS_URL")
    if settings.cursor_persist and cursor_url:
        # One cursor per reader of the stream: an audit deployment running beside the real
        # one, or a shard, must neither resume from nor overwrite another's.
        key = settings.cursor_key
        if audit_stream:
            key += f":{audit_stream}"
        if modulo:
            key += f":{shard}/{modulo}"
        cursor_store = CursorStore(cursor_url, key)
        start_cursor = await cursor_store.load(settings.cursor_max_age_seconds)
    else:
        logger.warning(
            "The jetstream cursor is not persisted (CURSOR_PERSIST off or no Redis URL): a "
            "restart will resume from the live tail and lose whatever it missed."
        )

    turbo_charger = TurboCharger(
        storage_instance=storage_instance,
        endpoint=settings.jetstream_hosts,
        modulo=modulo,
        shard=shard,
        settings=settings,
        start_cursor=start_cursor,
        cursor_store=cursor_store,
    )

    await turbo_charger.load_clients()
    logger.info("Hydrating from the public AppView (unauthenticated)")
    await turbo_charger.run()
