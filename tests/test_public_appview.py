"""Hydration reads the public AppView, unauthenticated, and nothing else.

Before: startup fetched users' session strings from the Graze API, resumed ten of them, and
hydrated every batch through a random user's PDS session -- so the service held and refreshed
users' credentials, and results carried that user's viewer state.
"""
import asyncio
import importlib.util
import sys
from pathlib import Path

import aiorwlock
import httpx
import pytest
from atproto import AsyncClient
from atproto_client.request import AsyncRequest
from prometheus_client import REGISTRY

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from social.graze.jetstream_turbo.app import turbocharger as turbocharger_module  # noqa: E402
from social.graze.jetstream_turbo.app.bluesky_api import (  # noqa: E402
    GET_POSTS, GET_PROFILES, BlueskyAPI, server_delay,
)
from social.graze.jetstream_turbo.app.config import Settings  # noqa: E402
from social.graze.jetstream_turbo.app.egress import EgressBase  # noqa: E402
from social.graze.jetstream_turbo.app.hydration import Hydration, LRUCache  # noqa: E402
from social.graze.jetstream_turbo.app.turbocharger import TurboCharger  # noqa: E402

APPVIEW = "https://appview.test"


def did(n):
    return f"did:plc:user{n:020d}"


def post_uri(n):
    return f"at://{did(n)}/app.bsky.feed.post/parent{n}"


def record(n):
    return {
        "did": did(n),
        "time_us": 1_000 + n,
        "kind": "commit",
        "commit": {
            "collection": "app.bsky.feed.post",
            "rkey": f"rkey{n}",
            "record": {
                "$type": "app.bsky.feed.post",
                "text": "hi",
                "reply": {"parent": {"uri": post_uri(n)}, "root": {"uri": post_uri(n)}},
            },
        },
    }


def profile_json(d):
    return {"did": d, "handle": f"{d[-6:]}.test", "displayName": f"User {d[-4:]}"}


def post_json(uri):
    author = uri[5:].split("/", 1)[0]
    return {
        "uri": uri,
        "cid": "bafyreie5737gdxlw5i64vzichcalba3z2v5n6icifvx5xytvske7mr3hpm",
        "author": profile_json(author),
        "record": {"$type": "app.bsky.feed.post", "text": "parent", "createdAt": "2026-11-24T00:00:00Z"},
        "indexedAt": "2026-11-24T00:00:00Z",
    }


class FakeAppView:
    """An httpx transport answering getProfiles/getPosts, with scripted failures."""

    def __init__(self, failures=None):
        self.calls = []  # (endpoint, batch size, authorization header)
        self.failures = list(failures or [])  # httpx.Response to return before succeeding

    def handle(self, request: httpx.Request) -> httpx.Response:
        endpoint = request.url.path.rsplit("/", 1)[-1]
        params = request.url.params
        items = params.get_list("actors") if endpoint == "app.bsky.actor.getProfiles" else params.get_list("uris")
        self.calls.append((endpoint, len(items), request.headers.get("authorization")))
        if self.failures:
            return self.failures.pop(0)
        if endpoint == "app.bsky.actor.getProfiles":
            return httpx.Response(200, json={"profiles": [profile_json(d) for d in items]})
        if endpoint == "app.bsky.feed.getPosts":
            return httpx.Response(200, json={"posts": [post_json(u) for u in items]})
        return httpx.Response(404, json={"error": "MethodNotImplemented"})

    def api(self, **kwargs):
        request = AsyncRequest(transport=httpx.MockTransport(self.handle))
        api = BlueskyAPI(AsyncClient(APPVIEW, request=request), **kwargs)
        api.slept = []

        async def sleep(delay):
            api.slept.append(delay)

        api._sleep = sleep
        return api


class RecordingEgress(EgressBase):
    name = "recording"

    def __init__(self):
        self.stored = []

    async def store_records(self, enriched_records):
        self.stored.extend(enriched_records)


@pytest.fixture(autouse=True)
def fresh_caches(monkeypatch):
    monkeypatch.setattr(Hydration, "_cache_lock", aiorwlock.RWLock())
    monkeypatch.setattr(Hydration, "_user_cache", LRUCache(1000))
    monkeypatch.setattr(Hydration, "_post_cache", LRUCache(1000))


def metric(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


def snapshot(endpoint):
    return {
        "2xx": metric("jetstream_turbo_appview_requests_total", endpoint=endpoint, status_class="2xx"),
        "4xx": metric("jetstream_turbo_appview_requests_total", endpoint=endpoint, status_class="4xx"),
        "5xx": metric("jetstream_turbo_appview_requests_total", endpoint=endpoint, status_class="5xx"),
        "429": metric("jetstream_turbo_appview_rate_limited_total", endpoint=endpoint),
        "retries": metric("jetstream_turbo_appview_retries_total", endpoint=endpoint),
        "failures": metric("jetstream_turbo_appview_failures_total", endpoint=endpoint),
    }


def delta(before, after):
    return {k: after[k] - before[k] for k in before if after[k] != before[k]}


def test_settings_carry_no_credentials_and_default_to_the_public_appview(monkeypatch):
    fields = Settings.model_fields
    assert "turbo_credential_secret" not in fields
    assert "graze_api_base_url" not in fields
    assert Settings().public_appview_url == "https://public.api.bsky.app"
    monkeypatch.setenv("PUBLIC_APPVIEW_URL", "https://other.appview.example")
    assert Settings().public_appview_url == "https://other.appview.example"
    assert importlib.util.find_spec("social.graze.jetstream_turbo.app.graze_api") is None


def test_startup_makes_no_network_call(monkeypatch):
    """Startup used to GET users' session strings from api.graze.social before anything else."""
    sent = []

    async def no_network(self, request, **kwargs):
        sent.append(str(request.url))
        raise AssertionError(f"unexpected request to {request.url}")

    monkeypatch.setattr(httpx.AsyncClient, "send", no_network)
    started = []

    async def run_from_jetstream(self):
        started.append(self)

    monkeypatch.setattr(TurboCharger, "run_from_jetstream", run_from_jetstream)
    settings = Settings(
        output_to_s3=False, output_to_sqs=False, output_to_redis=False,
        input_mode="websocket", cursor_redis_url=None, public_appview_url=APPVIEW,
    )
    asyncio.run(turbocharger_module.start_turbo_charger(settings))

    assert sent == []
    assert len(started) == 1
    assert started[0].api._client._base_url == f"{APPVIEW}/xrpc"
    assert started[0].api._client._session is None


def test_hydration_through_the_appview_pages_by_25_and_merges(monkeypatch):
    appview = FakeAppView()
    api = appview.api()
    records = [record(n) for n in range(30)]
    before = snapshot(GET_PROFILES)

    async def twice():
        first = await Hydration.hydrate_bulk(records, api)
        calls = len(appview.calls)
        await Hydration.hydrate_bulk(records, api)
        assert len(appview.calls) == calls  # The second pass is served from the caches.
        return first

    hydrated = asyncio.run(twice())

    profile_pages = sorted(size for ep, size, _ in appview.calls if ep == GET_PROFILES)
    post_pages = sorted(size for ep, size, _ in appview.calls if ep == GET_POSTS)
    assert profile_pages == [5, 25]
    assert post_pages == [5, 25]
    assert all(auth is None for _, _, auth in appview.calls)  # Unauthenticated.

    assert [r["time_us"] for r in hydrated] == [1_000 + n for n in range(30)]
    for n, enriched in enumerate(hydrated):
        meta = enriched["hydrated_metadata"]
        assert meta["user"]["did"] == did(n)
        assert meta["user"]["handle"] == profile_json(did(n))["handle"]
        assert meta["user"]["viewer"] is None  # No session, so no viewer state -- and none invented.
        assert meta["parent_post"]["uri"] == post_uri(n)
        assert meta["parent_post"]["author"]["did"] == did(n)
        assert meta["reply_post"] == meta["parent_post"]
        assert meta["mentions"] == {} and meta["quote_post"] is None
    assert delta(before, snapshot(GET_PROFILES)) == {"2xx": 2}


def test_a_429_waits_out_retry_after_then_succeeds():
    appview = FakeAppView(failures=[
        httpx.Response(429, headers={"Retry-After": "7"}, json={"error": "RateLimitExceeded"}),
    ])
    api = appview.api(max_attempts=3)
    before = snapshot(GET_PROFILES)

    profiles = asyncio.run(api.get_user_data_for_dids([did(1), did(2)]))

    assert set(profiles) == {did(1), did(2)}
    assert len(api.slept) == 1 and 7.0 <= api.slept[0] <= 8.0
    assert [ep for ep, _, _ in appview.calls] == [GET_PROFILES, GET_PROFILES]
    assert delta(before, snapshot(GET_PROFILES)) == {"2xx": 1, "4xx": 1, "429": 1, "retries": 1}


def test_retry_after_is_bounded_by_max_retry_after():
    appview = FakeAppView(failures=[httpx.Response(429, headers={"Retry-After": "3600"})])
    api = appview.api(max_retry_after=5.0)
    asyncio.run(api.hydrate_records_for_uris([post_uri(1)]))
    assert 5.0 <= api.slept[0] <= 6.0


def test_server_delay_reads_retry_after_and_ratelimit_reset():
    now = 1_800_000_000.0
    assert server_delay({"retry-after": "3"}, now) == 3.0
    assert server_delay({"Retry-After": "Thu, 15 Jan 2027 08:00:05 GMT"}, 1_800_000_000.0) is not None
    assert server_delay({"ratelimit-reset": str(int(now) + 12)}, now) == 12.0  # Unix timestamp.
    assert server_delay({"ratelimit-reset": "4"}, now) == 4.0  # A delay.
    assert server_delay({"ratelimit-reset": str(int(now) - 5)}, now) == 0.0
    assert server_delay({"retry-after": "2", "ratelimit-reset": str(int(now) + 50)}, now) == 2.0
    assert server_delay({}, now) is None
    assert server_delay({"retry-after": "soon"}, now) is None


def test_a_client_error_is_not_retried():
    appview = FakeAppView(failures=[httpx.Response(400, json={"error": "InvalidRequest"})])
    api = appview.api()
    before = snapshot(GET_POSTS)
    assert asyncio.run(api.hydrate_records_for_uris([post_uri(1)])) == {}
    assert len(appview.calls) == 1
    assert delta(before, snapshot(GET_POSTS)) == {"4xx": 1, "failures": 1}


def test_persistent_failure_egresses_records_exactly_as_unhydrated(monkeypatch):
    """A lookup that never succeeds leaves the record's metadata empty; the record still goes out."""
    monkeypatch.setattr(turbocharger_module, "backoff_delay", lambda *a, **k: 0)
    appview = FakeAppView(failures=[httpx.Response(503, json={"error": "Unavailable"})] * 100)
    api = appview.api(max_attempts=3)
    egress = RecordingEgress()
    tc = TurboCharger(egress, ["host.example"], settings=Settings(hydration_concurrency=2), api=api)
    records = [record(1), record(2)]
    before_profiles, before_posts = snapshot(GET_PROFILES), snapshot(GET_POSTS)

    async def run():
        return await (await tc._process_batch(records))

    assert asyncio.run(run()) is True
    assert egress.stored == Hydration.unhydrated_bulk(records)
    assert len(appview.calls) == 6  # Three attempts at each endpoint, then abandoned.
    assert len(api.slept) == 4
    for after, before in ((snapshot(GET_PROFILES), before_profiles), (snapshot(GET_POSTS), before_posts)):
        assert delta(before, after) == {"5xx": 3, "retries": 2, "failures": 1}
    assert tc.cursor_tracker.low_water() == 1_002
