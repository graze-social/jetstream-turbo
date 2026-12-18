"""The jetstream client must survive every way a connection ends, and resume without a gap.

Production's client was one `websockets.connect` with no reconnect and no cursor: any close,
refused handshake or stalled socket ended `run_stream`, the process exited 1, and the restart
subscribed at the live tail. 2026-12-18 07:55:53-07:56:37Z and 07:58:21-07:59:00Z are two such
exits: 2,346 posts created in those windows reached no feed.
"""
import asyncio
import json
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK, InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from social.graze.jetstream_turbo.app.client import (  # noqa: E402
    JetstreamClient, event_key, reconnect_reason,
)

HOSTS = ["a.example", "b.example", "c.example"]
MARGIN = 2_000_000


def handshake_503():
    return InvalidStatus(Response(503, "Service Unavailable", Headers()))


def closed_ok():
    return ConnectionClosedOK(Close(1000, "bye"), Close(1000, "bye"), True)


def closed_error():
    return ConnectionClosedError(Close(1011, "keepalive ping timeout"), None)


def message(time_us):
    """An event with no commit: never a candidate for repeat suppression."""
    return json.dumps({"did": "did:plc:x", "kind": "identity", "time_us": time_us})


def post(time_us, rkey, did="did:plc:author", operation="create", rev=None):
    return json.dumps({
        "did": did,
        "kind": "commit",
        "time_us": time_us,
        "commit": {
            "rev": rev or f"rev-{rkey}-{operation}",
            "operation": operation,
            "collection": "app.bsky.feed.post",
            "rkey": rkey,
            "record": {"text": rkey},
        },
    })


class FakeSocket:
    """Delivers `messages`, then ends the way a real connection would: by raising `end`."""

    def __init__(self, messages, end):
        self.messages = list(messages)
        self.end = end

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def recv(self):
        if self.messages:
            return self.messages.pop(0)
        if self.end is None:
            await asyncio.Event().wait()  # Silent forever.
        raise self.end


class RefusedConnection:
    """What `websockets.connect` does when the handshake or the socket fails."""

    def __init__(self, error):
        self.error = error

    async def __aenter__(self):
        raise self.error

    async def __aexit__(self, *exc):
        return False


def scripted_client(script, **kwargs):
    client = JetstreamClient(HOSTS, **kwargs)
    client._host_index = 0
    urls = []

    def connect(url):
        urls.append(url)
        step = script.pop(0)
        return RefusedConnection(step) if isinstance(step, BaseException) else step

    async def no_sleep(_delay):
        return None

    client._connect = connect
    client._sleep = no_sleep
    return client, urls


async def take(client, n):
    out = []
    stream = client.run_stream()
    async for msg in stream:
        out.append(msg)
        if len(out) == n:
            break
    await stream.aclose()
    return out


def host(url):
    return urlparse(url).hostname


def cursor(url):
    values = parse_qs(urlparse(url).query).get("cursor")
    return int(values[0]) if values else None


def rkeys(messages):
    return [m["commit"]["rkey"] for m in messages]


def test_a_refused_handshake_reconnects_to_another_host():
    """A 503 used to escape `run_stream` and exit the process."""
    client, urls = scripted_client([
        handshake_503(),
        FakeSocket([message(10_000_000)], None),
    ])

    got = asyncio.run(take(client, 1))

    assert [m["time_us"] for m in got] == [10_000_000]
    assert [host(u) for u in urls] == ["a.example", "b.example"]
    assert cursor(urls[1]) is None  # Nothing seen yet: nothing to resume from.
    assert client.reconnects == 1


def test_a_clean_close_reconnects_from_the_last_cursor_less_the_margin():
    """`async for` ends quietly on ConnectionClosedOK, which used to end the stream."""
    client, urls = scripted_client([
        FakeSocket([message(10_000_000), message(11_000_000)], closed_ok()),
        FakeSocket([message(10_500_000), message(12_000_000)], closed_error()),
        FakeSocket([message(13_000_000)], None),
    ])

    got = asyncio.run(take(client, 5))

    assert [m["time_us"] for m in got] == [
        10_000_000, 11_000_000, 10_500_000, 12_000_000, 13_000_000,
    ]
    assert [host(u) for u in urls] == ["a.example", "b.example", "c.example"]
    assert cursor(urls[1]) == 11_000_000 - MARGIN
    assert cursor(urls[2]) == 12_000_000 - MARGIN


@pytest.mark.parametrize("error, reason", [
    (OSError("connection refused"), "os_error"),
    (TimeoutError(), "timeout"),
    (RuntimeError("anything else"), "other"),
])
def test_socket_errors_and_timeouts_reconnect_too(error, reason):
    assert reconnect_reason(error) == reason
    client, urls = scripted_client([error, error, FakeSocket([message(5_000_000)], None)])

    got = asyncio.run(take(client, 1))

    assert len(got) == 1
    assert [host(u) for u in urls] == ["a.example", "b.example", "c.example"]
    assert client.reconnects == 2


def test_a_silent_connection_is_abandoned():
    """
    Open, delivering nothing: treated as dead after `idle_timeout`. This is the 2026-12-18
    shape -- the host went quiet at 07:55:53 and the socket only died 43 s later.
    """
    client, urls = scripted_client(
        [FakeSocket([message(7_000_000)], None), FakeSocket([message(8_000_000)], None)],
        idle_timeout=0.01,
    )

    got = asyncio.run(take(client, 2))

    assert [m["time_us"] for m in got] == [7_000_000, 8_000_000]
    assert cursor(urls[1]) == 7_000_000 - MARGIN


def test_hosts_rotate_round_robin_and_wrap():
    client, urls = scripted_client([OSError()] * 4 + [FakeSocket([message(1)], None)])
    asyncio.run(take(client, 1))
    assert [host(u) for u in urls] == [
        "a.example", "b.example", "c.example", "a.example", "b.example",
    ]


def test_a_persisted_start_cursor_is_used_with_the_margin():
    client, urls = scripted_client(
        [FakeSocket([message(50_000_000)], None)], cursor=40_000_000,
    )
    asyncio.run(take(client, 1))
    assert cursor(urls[0]) == 40_000_000 - MARGIN


def test_garbage_frames_are_skipped_not_fatal():
    client, _ = scripted_client([
        FakeSocket(["not json", "[1, 2]", message(9_000_000)], None),
    ])
    got = asyncio.run(take(client, 1))
    assert got[0]["time_us"] == 9_000_000


# --- Nothing is yielded twice because of a resume -------------------------------------------


def test_events_re_sent_inside_the_margin_are_not_yielded_twice():
    """
    The stall of 07:55:53: the last events read are `a` and `b`; the resumed connection
    re-sends both (its cursor is 2 s back) and then the posts made during the stall.
    """
    client, urls = scripted_client([
        FakeSocket([post(10_000_000, "a"), post(11_000_000, "b")], closed_error()),
        FakeSocket(
            [post(10_000_400, "a"), post(11_000_300, "b"), post(11_500_000, "c"),
             post(30_000_000, "d")],
            None,
        ),
    ])

    got = asyncio.run(take(client, 4))

    assert rkeys(got) == ["a", "b", "c", "d"]
    assert cursor(urls[1]) == 11_000_000 - MARGIN
    assert client.repeats_skipped == 2


def test_another_hosts_later_stamp_on_a_seen_event_is_still_a_repeat():
    """Hosts stamp `time_us` from their own clocks; the same event can read later on the next."""
    client, _ = scripted_client([
        FakeSocket([post(10_000_000, "a")], closed_ok()),
        FakeSocket([post(10_900_000, "a"), post(12_500_000, "b")], None),
    ])
    assert rkeys(asyncio.run(take(client, 2))) == ["a", "b"]


def test_an_edit_and_a_delete_of_a_seen_post_are_not_repeats():
    """Same record, different commit: an update or delete must always get through."""
    client, _ = scripted_client([
        FakeSocket([post(10_000_000, "a")], closed_ok()),
        FakeSocket(
            [post(10_000_000, "a"), post(10_200_000, "a", operation="update"),
             post(10_300_000, "a", operation="delete")],
            None,
        ),
    ])
    got = asyncio.run(take(client, 3))
    assert [m["commit"]["operation"] for m in got] == ["create", "update", "delete"]


def test_past_the_margin_nothing_is_ever_suppressed():
    """
    Outside the window a resume can re-send, a key seen before is not checked at all: the
    suppression cannot eat anything in normal running.
    """
    client, _ = scripted_client([
        FakeSocket([post(10_000_000, "a")], closed_ok()),
        FakeSocket([post(12_000_001, "z"), post(12_000_002, "a")], None),
    ])
    assert rkeys(asyncio.run(take(client, 3))) == ["a", "z", "a"]
    assert client.repeats_skipped == 0


def test_a_second_drop_while_re_reading_keeps_suppressing():
    client, urls = scripted_client([
        FakeSocket([post(10_000_000, "a"), post(11_000_000, "b")], closed_error()),
        FakeSocket([post(10_000_000, "a")], closed_error()),  # Dies while re-reading.
        FakeSocket([post(10_000_000, "a"), post(11_000_000, "b"), post(11_400_000, "c")], None),
    ])
    assert rkeys(asyncio.run(take(client, 3))) == ["a", "b", "c"]
    # Each resume asks for a point no later than the one before it.
    assert cursor(urls[1]) == 11_000_000 - MARGIN
    assert cursor(urls[2]) == 10_000_000 - MARGIN


def test_a_restarted_process_repeats_its_margin_rather_than_guess():
    """No memory of what the last process yielded: everything from the cursor comes through."""
    client, _ = scripted_client(
        [FakeSocket([post(38_500_000, "a"), post(41_000_000, "b")], None)], cursor=40_000_000,
    )
    assert rkeys(asyncio.run(take(client, 2))) == ["a", "b"]


def test_identity_and_account_events_are_never_treated_as_repeats():
    assert event_key({"did": "did:plc:x", "kind": "identity", "time_us": 1}) is None
    assert event_key({"did": "did:plc:x", "kind": "commit", "commit": {"rkey": "a"}}) is None
    client, _ = scripted_client([
        FakeSocket([message(10_000_000)], closed_ok()),
        FakeSocket([message(10_000_000), message(10_000_001)], None),
    ])
    assert len(asyncio.run(take(client, 3))) == 3


def test_the_memory_of_seen_events_is_bounded():
    client, _ = scripted_client(
        [FakeSocket([post(1_000 + i, f"r{i}") for i in range(50)], None)], dedup_window=10,
    )
    asyncio.run(take(client, 50))
    assert len(client._recent) == 10


def test_the_library_keepalive_is_off_exactly_when_the_idle_timeout_is_on(monkeypatch):
    """
    Reading a replay at a set pace delays the pong behind the backlog, and the library then
    closes a healthy socket. Silence on the firehose is the liveness check instead -- but
    never leave a connection with no check at all.
    """
    import websockets
    calls = []
    monkeypatch.setattr(websockets, "connect", lambda url, **kwargs: calls.append(kwargs))

    JetstreamClient(HOSTS, idle_timeout=15.0)._connect("wss://a.example/subscribe")
    JetstreamClient(HOSTS, idle_timeout=None)._connect("wss://a.example/subscribe")

    assert calls == [{"ping_interval": None}, {}]
