import asyncio
import email.utils
import logging
import random
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, TypeVar

from atproto import AsyncClient, models
from atproto_client.exceptions import AtProtocolError, RequestErrorBase
from atproto_client.request import AsyncRequest

from social.graze.jetstream_turbo.app.config import Settings
from social.graze.jetstream_turbo.app.metrics import (
    appview_failures,
    appview_rate_limited,
    appview_requests,
    appview_retries,
)
from social.graze.jetstream_turbo.app.utility import backoff_delay

T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")

GET_PROFILES = "app.bsky.actor.getProfiles"
GET_POSTS = "app.bsky.feed.getPosts"
PAGE_SIZE = 25  # The lexicon maximum for both getProfiles and getPosts.

# Bluesky's `ratelimit-reset` is a unix timestamp; a smaller value is read as a delay.
_EPOCH_THRESHOLD = 1_000_000_000

logger = logging.getLogger(__name__)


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
    def from_settings(cls, settings: Settings, request: Optional[AsyncRequest] = None) -> "BlueskyAPI":
        # The SDK only refreshes or attaches auth when a session exists; without login() it
        # sends plain unauthenticated XRPC queries.
        client = AsyncClient(settings.public_appview_url, request=request)
        return cls(
            client,
            max_attempts=settings.appview_max_attempts,
            backoff_cap=settings.appview_backoff_cap_seconds,
            max_retry_after=settings.appview_max_retry_after_seconds,
        )

    async def aclose(self):
        await self._client.request.close()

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
                appview_requests.labels(endpoint=endpoint, status_class=status_class(status)).inc()
                if status == 429:
                    appview_rate_limited.labels(endpoint=endpoint).inc()
                retryable = status is None or status == 429 or status >= 500
                if not retryable or attempt >= self.max_attempts:
                    appview_failures.labels(endpoint=endpoint).inc()
                    raise
                delay = self._retry_delay(attempt, status, headers)
                appview_retries.labels(endpoint=endpoint).inc()
                logger.warning(
                    "%s failed (status %s, attempt %d/%d); retrying in %.1fs",
                    endpoint, status, attempt, self.max_attempts, delay,
                )
                await self._sleep(delay)
            else:
                appview_requests.labels(endpoint=endpoint, status_class="2xx").inc()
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
        """Fetch profiles for many DIDs, in pages of 25."""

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
        """Fetch posts for many URIs, in pages of 25."""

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
