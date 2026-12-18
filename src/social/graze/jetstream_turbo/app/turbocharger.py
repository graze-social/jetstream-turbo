import json
import os
import random
import asyncio
import logging
from typing import AsyncGenerator, List, Optional

from social.graze.jetstream_turbo.app.client import JetstreamClient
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
        endpoint: str,
        *,
        modulo: int = None,
        shard: int = None,
    ):
        self.endpoint = endpoint
        self.modulo = modulo
        self.shard = shard

        self.client = JetstreamClient(endpoint)
        self.buffer = []
        self.semaphore = asyncio.Semaphore(100)
        self.storage = storage_instance

    async def load_clients(self):
        # One unauthenticated client against the public AppView; no account sessions.
        self.bluesky_clients = [BlueskyAPI.public()]

    async def run(self) -> AsyncGenerator[List[dict], None]:
        """
        Reads raw messages from the jetstream, buffers them in groups of 100,
        hydrates them in parallel, and yields the enriched records.
        """
        async for record in self.client.run_stream():
            if (not self.modulo and not self.shard) or (
                record.get("time_us") % self.modulo == self.shard
            ):
                self.buffer.append(record)
            if len(self.buffer) >= BATCH_SIZE:
                await self._process_batch()

        # Process any leftover records if the stream ends
        if self.buffer:
            await self._process_batch()

    async def _process_batch(self):
        """
        Processes a batch of up to 100 records by hydrating them in bulk.
        """
        batch = self.buffer[:BATCH_SIZE]
        self.buffer = self.buffer[BATCH_SIZE:]

        await self.semaphore.acquire()
        asyncio.create_task(self._hydrate_and_release(batch, self.semaphore))

    async def _hydrate_and_release(
        self, records: List[dict], semaphore: asyncio.Semaphore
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
            await self.storage.store_records(enriched)
        except Exception as ex:  # pylint: disable=broad-exception-caught
            logger.error("Batch of %d records was NOT egressed: %r", len(records), ex, exc_info=True)
        finally:
            semaphore.release()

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

    turbo_charger = TurboCharger(
        storage_instance=storage_instance,
        endpoint=random.choice(settings.jetstream_hosts),
        modulo=modulo,
        shard=shard,
    )

    await turbo_charger.load_clients()
    logger.info("Hydrating from the public AppView (unauthenticated)")
    await turbo_charger.run()
