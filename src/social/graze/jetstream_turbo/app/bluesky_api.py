import asyncio
import email.utils
import logging
import os
import random
import time
from collections import Counter
from typing import Any, Awaitable, Callable, Dict, List, Optional, TypeVar

from atproto import AsyncClient, models
from atproto_client.exceptions import AtProtocolError, RequestErrorBase

T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")

GET_PROFILES = "app.bsky.actor.getProfiles"
GET_POSTS = "app.bsky.feed.getPosts"
PAGE_SIZE = 25  # The lexicon maximum for both getProfiles and getPosts.

# Bluesky's `ratelimit-reset` is a unix timestamp; a smaller value is read as a delay.
_EPOCH_THRESHOLD = 1_000_000_000

logger = logging.getLogger(__name__)

# Per-process request counters, logged once a minute by `log_stats` (this image has no
# Prometheus endpoint). Keys: (endpoint, outcome), outcome one of 2xx/4xx/5xx/error/429/retry/failed.
STATS: Counter = Counter()


def status_class(status: Optional[int]) -> str:
    """ "2xx".."5xx" for an HTTP status, "error" when no response came back at all. """
    if status is None:
        return "error"
    return f"{status // 100}xx"


def server_delay(headers: Optional[Dict[str, Any]], now: Optional[float] = None) -> Optional[float]:
    """
    Seconds the server asked us to wait: `Retry-After` (seconds or an HTTP date) first, then
    `ratelimit-reset` (a unix timestamp, or seconds). None if neither is present and parseable.
    """
    if not headers:
        return None
    headers = {str(k).lower(): v for k, v in headers.items()}
    now = time.time() if now is None else now

    retry_after = headers.get("retry-after")
    if retry_after is not None:
        try:
            return max(0.0, float(retry_after))
        except (TypeError, ValueError):
            try:
                return max(0.0, email.utils.parsedate_to_datetime(str(retry_after)).timestamp() - now)
            except (TypeError, ValueError, IndexError):
                pass

    reset = headers.get("ratelimit-reset")
    if reset is not None:
        try:
            value = float(reset)
        except (TypeError, ValueError):
            return None
        return max(0.0, value - now) if value >= _EPOCH_THRESHOLD else max(0.0, value)
    return None


def backoff_delay(attempt: int, *, base: float = 0.5, cap: float = 10.0) -> float:
    """ Exponential backoff with full jitter: uniform(0, min(cap, base * 2**(attempt-1))). """
    return random.uniform(0, min(cap, base * 2 ** max(0, attempt - 1)))


async def log_stats(interval: float = 60.0):
    """ Log the AppView request counters accumulated over each interval, then reset them. """
    while True:
        await asyncio.sleep(interval)
        snapshot = dict(STATS)
        STATS.clear()
        parts = ", ".join(f"{e} {o}={n}" for (e, o), n in sorted(snapshot.items()))
        logger.info("appview requests in the last %ds: %s", int(interval), parts or "none")


class BlueskyAPI:
    """
    Unauthenticated client for the public Bluesky AppView. Fetches profiles and posts in pages
    of 25, retrying throttled (429) and failing (5xx, network) requests with backoff.

    No session is held, so results carry no viewer state for any account.
    """

    def __init__(
        self,
        client: AsyncClient,
        *,
        max_attempts: int = 4,
        backoff_base: float = 0.5,
        backoff_cap: float = 10.0,
        max_retry_after: float = 60.0,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ):
        self._client = client
        self.max_attempts = max(1, max_attempts)
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.max_retry_after = max_retry_after
        self._sleep = sleep

    @classmethod
    def public(cls, request=None) -> "BlueskyAPI":
        # The SDK only refreshes or attaches auth when a session exists; without login() it
        # sends plain unauthenticated XRPC queries.
        url = os.getenv("PUBLIC_APPVIEW_URL", "https://public.api.bsky.app")
        kwargs = {"request": request} if request is not None else {}
        return cls(
            AsyncClient(url, **kwargs),
            max_attempts=int(os.getenv("APPVIEW_MAX_ATTEMPTS", "4")),
            backoff_cap=float(os.getenv("APPVIEW_BACKOFF_CAP_SECONDS", "10")),
            max_retry_after=float(os.getenv("APPVIEW_MAX_RETRY_AFTER_SECONDS", "60")),
        )

    def _retry_delay(self, attempt: int, status: Optional[int], headers: Optional[Dict[str, Any]]) -> float:
        delay = backoff_delay(attempt, base=self.backoff_base, cap=self.backoff_cap)
        if status == 429 or (status is not None and status >= 500):
            asked = server_delay(headers)
            if asked is not None:
                # At least what the server asked (bounded), plus jitter, so the batches that were
                # throttled together do not all come back together.
                delay = max(delay, min(asked, self.max_retry_after) + random.uniform(0, 1.0))
        return delay

    async def _call(self, endpoint: str, fn: Callable[[], Awaitable[T]]) -> T:
        """ Call `fn`, retrying 429, 5xx and network errors. Raises once attempts run out. """
        attempt = 0
        while True:
            attempt += 1
            try:
                result = await fn()
            except RequestErrorBase as e:
                response = e.response
                status = getattr(response, "status_code", None)
                headers = getattr(response, "headers", None)
                STATS[(endpoint, status_class(status))] += 1
                if status == 429:
                    STATS[(endpoint, "429")] += 1
                retryable = status is None or status == 429 or status >= 500
                if not retryable or attempt >= self.max_attempts:
                    STATS[(endpoint, "failed")] += 1
                    raise
                delay = self._retry_delay(attempt, status, headers)
                STATS[(endpoint, "retry")] += 1
                logger.warning(
                    "%s failed (status %s, attempt %d/%d); retrying in %.1fs",
                    endpoint, status, attempt, self.max_attempts, delay,
                )
                await self._sleep(delay)
            else:
                STATS[(endpoint, "2xx")] += 1
                return result

    async def _chunked_map(
        self,
        items: List[T],
        chunk_size: int,
        fetcher: Callable[[List[T]], Awaitable[Dict[K, V]]],
    ) -> Dict[K, V]:
        """Split `items` into chunks, call `fetcher` on each, and merge the dicts."""
        if not items:
            return {}
        tasks = [
            fetcher(items[i : i + chunk_size]) for i in range(0, len(items), chunk_size)
        ]
        chunks = await asyncio.gather(*tasks)
        merged: Dict[K, V] = {}
        for d in chunks:
            merged.update(d)
        return merged

    async def get_user_data_for_dids(
        self, dids: List[str]
    ) -> Dict[str, models.AppBskyActorDefs.ProfileViewDetailed]:
        """Fetch profiles for many DIDs, in pages of 25. A page that still fails is left empty."""

        async def fetch_profiles(sub: List[str]):
            try:
                resp = await self._call(
                    GET_PROFILES, lambda: self._client.app.bsky.actor.get_profiles({"actors": sub})
                )
                return {p.did: p for p in resp.profiles}
            except AtProtocolError as e:
                logger.error("Exception fetching profiles: %s", e)
                return {}

        return await self._chunked_map(dids, PAGE_SIZE, fetch_profiles)

    async def hydrate_records_for_uris(
        self, uris: List[str]
    ) -> Dict[str, models.AppBskyFeedDefs.PostView]:
        """Fetch posts for many URIs, in pages of 25. A page that still fails is left empty."""

        async def fetch_posts(sub: List[str]):
            try:
                resp = await self._call(
                    GET_POSTS, lambda: self._client.app.bsky.feed.get_posts({"uris": sub})
                )
                return {p.uri: p for p in resp.posts}
            except AtProtocolError as e:
                logger.error("Exception fetching posts: %s", e)
                return {}

        return await self._chunked_map(uris, PAGE_SIZE, fetch_posts)
