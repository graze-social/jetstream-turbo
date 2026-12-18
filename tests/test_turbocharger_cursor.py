"""The turbocharger must persist a cursor a restart can trust, pace a replayed backlog, and
not lose a batch to one failed write.

Runs against production's own `TurboCharger`, with hydration and the two sinks faked.
"""
import asyncio
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

# `Settings.stream_name` takes its default from the environment when the module is imported,
# and has none without it; production always sets it.
os.environ.setdefault("STREAM_NAME", "hydrated_jetstream")

from social.graze.jetstream_turbo.app import turbocharger as turbocharger_module  # noqa: E402
from social.graze.jetstream_turbo.app.config import Settings  # noqa: E402
from social.graze.jetstream_turbo.app.hydration import Hydration  # noqa: E402
from social.graze.jetstream_turbo.app.turbocharger import (  # noqa: E402
    BATCH_SIZE, TurboCharger, start_turbo_charger,
)

SECOND = 1_000_000


def record(time_us):
    return {
        "did": "did:plc:author",
        "time_us": time_us,
        "kind": "commit",
        "commit": {"rev": f"rev{time_us}", "operation": "create",
                   "collection": "app.bsky.feed.post", "rkey": f"rkey{time_us}",
                   "record": {"text": "hi"}},
    }


class FakeStorage:
    """Production's `Egress` shape: `store_records` writes SQLite, then pushes to the stream."""

    def __init__(self, store_failures=0, push_failures=0):
        self.store_failures = store_failures
        self.push_failures = push_failures
        self.sqlite = []
        self.stream = []

    async def store_records(self, enriched):
        if self.store_failures:
            self.store_failures -= 1
            raise OSError("disk full")
        self.sqlite.extend(enriched)
        await self.push_batch_to_stream(enriched)

    async def push_batch_to_stream(self, batch):
        if self.push_failures:
            self.push_failures -= 1
            raise ConnectionError("redis down")
        self.stream.extend(batch)


class FakeCursorStore:
    def __init__(self, value=None):
        self.value = value
        self.saved = []
        self.key = None

    async def load(self, max_age_seconds):
        return self.value

    async def save(self, cursor):
        self.saved.append(cursor)
        self.value = cursor
        return True


class ScriptedClient:
    """Stands in for JetstreamClient: yields the given records, then goes quiet forever."""

    def __init__(self, records):
        self.records = list(records)
        self.reconnects = 0
        self.repeats_skipped = 0

    async def run_stream(self):
        for r in self.records:
            yield r
        await asyncio.Event().wait()


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    async def passthrough(records, clients):
        return [{"at_uri": r["commit"]["rkey"], "time_us": r["time_us"]} for r in records]

    monkeypatch.setattr(Hydration, "hydrate_bulk", staticmethod(passthrough))
    # Zero every backoff: delay is `... * (0.5 + random.random())`.
    monkeypatch.setattr(turbocharger_module.random, "random", lambda: -0.5)


def charger(storage, records=(), cursor_store=None, **settings):
    tc = TurboCharger(storage, ["a.example", "b.example"], settings=Settings(**settings),
                      cursor_store=cursor_store)
    tc.client = ScriptedClient(records)
    return tc


async def settle(tc):
    while tc._in_flight:
        await asyncio.gather(*tc._in_flight, return_exceptions=True)


def test_every_configured_host_reaches_the_client():
    """One host picked at startup meant a restart was the only way off a bad one."""
    tc = TurboCharger(FakeStorage(), ["a.example", "b.example"], settings=Settings(),
                      start_cursor=123 * SECOND)
    assert tc.client.endpoints == ["a.example", "b.example"]
    assert tc.client.cursor == 123 * SECOND
    assert tc.client.idle_timeout == 15.0


def test_the_cursor_waits_for_the_oldest_batch_still_in_flight(monkeypatch):
    gates = {}

    async def gated(records, clients):
        first = records[0]["time_us"]
        gates[first] = asyncio.Event()
        if first == 100:           # The oldest batch is the slow one.
            await gates[first].wait()
        return [{"at_uri": r["commit"]["rkey"], "time_us": r["time_us"]} for r in records]

    monkeypatch.setattr(Hydration, "hydrate_bulk", staticmethod(gated))
    store = FakeCursorStore()
    storage = FakeStorage()

    async def run():
        tc = charger(storage, cursor_store=store)
        tc.buffer = [record(100 + i) for i in range(2 * BATCH_SIZE)]
        await tc._process_batch()
        await tc._process_batch()
        await asyncio.sleep(0.01)                       # The second batch finishes first.
        assert len(storage.stream) == BATCH_SIZE
        await tc.flush_cursor()
        assert store.saved == [100]                     # Not 119: the first is still out.

        gates[100].set()
        await settle(tc)
        await tc.flush_cursor()
        assert store.saved == [100, 100 + 2 * BATCH_SIZE - 1]

    asyncio.run(run())


def test_a_failed_archive_write_no_longer_keeps_the_batch_off_the_stream():
    """`store_records` writes SQLite first; when that raised, the stream never got the batch."""
    storage = FakeStorage(store_failures=1)

    async def run():
        tc = charger(storage)
        tc.buffer = [record(100 + i) for i in range(BATCH_SIZE)]
        await tc._process_batch()
        await settle(tc)
        return tc

    tc = asyncio.run(run())
    assert len(storage.stream) == BATCH_SIZE
    assert storage.sqlite == []                          # Not retried into the archive.
    assert tc.cursor_tracker.low_water() == 100 + BATCH_SIZE - 1


def test_a_redis_blip_is_retried_without_writing_the_archive_twice():
    storage = FakeStorage(push_failures=2)

    async def run():
        tc = charger(storage)
        tc.buffer = [record(100 + i) for i in range(BATCH_SIZE)]
        await tc._process_batch()
        await settle(tc)
        return tc

    tc = asyncio.run(run())
    assert len(storage.stream) == BATCH_SIZE
    assert len(storage.sqlite) == BATCH_SIZE
    assert tc.cursor_tracker.low_water() == 100 + BATCH_SIZE - 1


def test_a_batch_that_never_gets_out_holds_the_cursor_and_the_stream_goes_on():
    storage = FakeStorage(push_failures=3)               # All three attempts.

    async def run():
        tc = charger(storage)
        tc.buffer = [record(100 + i) for i in range(2 * BATCH_SIZE)]
        await tc._process_batch()
        await settle(tc)
        assert tc.cursor_tracker.low_water() == 100      # Held at the failed batch.
        await tc._process_batch()
        await settle(tc)
        return tc

    tc = asyncio.run(run())
    assert [r["time_us"] for r in storage.stream] == list(range(110, 120))
    assert tc.cursor_tracker.low_water() == 100
    assert tc.semaphore._value == 100                    # Nothing leaked.


def test_run_saves_the_cursor_as_it_goes_and_once_more_on_the_way_out():
    store = FakeCursorStore()
    storage = FakeStorage()
    now = int(time.time() * SECOND)
    records = [record(now + i) for i in range(2 * BATCH_SIZE + 3)]

    async def run():
        tc = charger(storage, records, cursor_store=store, cursor_flush_interval_seconds=0.01)
        task = asyncio.create_task(tc.run())
        await asyncio.sleep(0.1)
        assert store.saved[-1] == now + 2 * BATCH_SIZE - 1
        task.cancel()                                    # SIGTERM.
        with pytest.raises(asyncio.CancelledError):
            await task
        return tc

    tc = asyncio.run(run())
    assert len(storage.stream) == 2 * BATCH_SIZE
    assert len(tc.buffer) == 3                           # Never egressed, and never passed:
    assert store.value < tc.buffer[0]["time_us"]         # a restart replays them.


def test_a_replayed_backlog_is_read_at_the_catchup_speed_not_all_at_once():
    slept = []

    async def run():
        tc = charger(FakeStorage(), catchup_speed=2.0, catchup_lag_seconds=5.0)

        async def fake_sleep(delay):
            slept.append(delay)

        tc._sleep = fake_sleep
        behind = int((time.time() - 60) * SECOND)        # A minute-old cursor.
        for i in range(5):
            await tc._pace(record(behind + i * SECOND))  # One second of stream apart.
        return tc

    tc = asyncio.run(run())
    # Second k of the stream is due k/2 s after the first: 0.5, 1.0, 1.5, 2.0.
    assert [round(s, 1) for s in slept] == [0.5, 1.0, 1.5, 2.0]
    assert tc._catchup is not None


def test_the_live_tail_is_never_paced():
    slept = []

    async def run():
        tc = charger(FakeStorage())

        async def fake_sleep(delay):
            slept.append(delay)

        tc._sleep = fake_sleep
        now = int(time.time() * SECOND)
        for i in range(500):                             # An on-the-hour burst, all current.
            await tc._pace(record(now + i))
        await tc._pace({"did": "did:plc:x", "kind": "identity"})   # No time_us at all.

    asyncio.run(run())
    assert slept == []


def test_pacing_ends_when_the_stream_is_current_again():
    async def run():
        tc = charger(FakeStorage())

        async def fake_sleep(_delay):
            return None

        tc._sleep = fake_sleep
        await tc._pace(record(int((time.time() - 30) * SECOND)))
        assert tc._catchup is not None
        await tc._pace(record(int(time.time() * SECOND)))
        assert tc._catchup is None

    asyncio.run(run())


def test_catchup_speed_zero_turns_pacing_off():
    async def run():
        tc = charger(FakeStorage(), catchup_speed=0)
        tc._sleep = None                                 # Would raise if awaited.
        await tc._pace(record(int((time.time() - 600) * SECOND)))

    asyncio.run(run())


# --- start_turbo_charger: where the cursor is kept, and that a restart starts from it -------


class StopHere(Exception):
    pass


def start(monkeypatch, tmp_path, env, stored=None):
    made = {}

    class Store(FakeCursorStore):
        def __init__(self, url, key):
            super().__init__(stored)
            made["url"], made["key"] = url, key

    async def no_clients(self):
        return None

    async def stop(self):
        made["charger"] = self
        raise StopHere

    for name in ("REDIS_URL", "CURSOR_REDIS_URL", "CURSOR_PERSIST", "CURSOR_KEY",
                 "AUDIT_STREAM_NAME", "JETSTREAM_HOSTS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DB_DIR", str(tmp_path))
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(turbocharger_module, "CursorStore", Store)
    monkeypatch.setattr(TurboCharger, "load_clients", no_clients)
    monkeypatch.setattr(TurboCharger, "run", stop)

    async def run():
        try:
            await start_turbo_charger()
        except StopHere:
            pass
        turbocharger_module._STATS_TASK.cancel()

    asyncio.run(run())
    return made


def test_a_restart_resumes_from_the_persisted_cursor_in_the_stream_redis(monkeypatch, tmp_path):
    made = start(monkeypatch, tmp_path, {"REDIS_URL": "redis://stream-redis:6379/0"},
                 stored=1_797_580_553 * SECOND)
    assert made["url"] == "redis://stream-redis:6379/0"
    assert made["key"] == "jetstream_turbo:cursor"       # What jetstream-ingest-watch reads.
    assert made["charger"].client.cursor == 1_797_580_553 * SECOND
    assert made["charger"].cursor_store is not None


def test_the_configured_hosts_are_all_handed_over(monkeypatch, tmp_path):
    made = start(monkeypatch, tmp_path, {
        "REDIS_URL": "redis://r",
        "JETSTREAM_HOSTS": '["jetstream1.us-east.bsky.network","jetstream2.us-east.bsky.network"]',
    })
    assert made["charger"].client.endpoints == [
        "jetstream1.us-east.bsky.network", "jetstream2.us-east.bsky.network",
    ]


def test_an_audit_deployment_keeps_its_own_cursor(monkeypatch, tmp_path):
    made = start(monkeypatch, tmp_path, {
        "REDIS_URL": "redis://r", "STREAM_NAME": "hydrated_jetstream",
        "AUDIT_STREAM_NAME": "hydrated_jetstream_audit",
    })
    assert made["key"] == "jetstream_turbo:cursor:hydrated_jetstream_audit"


def test_cursor_persist_off_is_the_old_behaviour(monkeypatch, tmp_path):
    made = start(monkeypatch, tmp_path, {"REDIS_URL": "redis://r", "CURSOR_PERSIST": "0"})
    assert "key" not in made
    assert made["charger"].cursor_store is None
    assert made["charger"].client.cursor is None
