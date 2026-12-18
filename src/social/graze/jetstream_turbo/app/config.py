import os
import asyncio
from typing import Annotated, Final, List, Optional
import logging
from aio_statsd import TelegrafStatsdClient
from pydantic import (
    field_validator,
    PostgresDsn,
    RedisDsn,
)
import base64
from pydantic_settings import BaseSettings, NoDecode
from aiohttp import web
from cryptography.fernet import Fernet
from aiohttp import ClientSession
from redis import asyncio as redis


logger = logging.getLogger(__name__)


class Settings(BaseSettings):
    stream_name: str = os.getenv("STREAM_NAME")

    jetstream_hosts: List[str] = [
        "jetstream1.us-east.bsky.network",
        "jetstream2.us-east.bsky.network",
        "jetstream1.us-west.bsky.network",
        "jetstream2.us-west.bsky.network",
    ]
    # Everything in this block is overridable by the upper-cased env var of the same name,
    # and carries the same names and meanings as on `main`.

    # Jetstream reconnects: backoff ceiling, and how long an open but silent connection is
    # trusted before it is treated as dead. The post firehose is never quiet for 15 seconds.
    reconnect_max_backoff_seconds: float = 30.0
    jetstream_idle_timeout_seconds: float = 15.0

    # Persisted cursor, in the Redis the stream is written to (REDIS_URL) unless
    # CURSOR_REDIS_URL says otherwise; CURSOR_PERSIST=0 turns it off. A cursor older than
    # `cursor_max_age_seconds` is ignored rather than replayed: jetstream retains ~36h, and
    # replaying a day by accident is its own outage. `cursor_resume_margin_seconds` is re-read
    # on every resume, so the clock skew between jetstream hosts cannot open a gap.
    cursor_persist: bool = True
    cursor_redis_url: Optional[str] = None
    cursor_key: str = "jetstream_turbo:cursor"
    cursor_max_age_seconds: float = 1800.0
    cursor_flush_interval_seconds: float = 1.0
    cursor_resume_margin_seconds: float = 2.0
    # How long a batch that failed to egress holds the cursor back for a restart to replay.
    cursor_hold_seconds: float = 120.0

    # Catching up after a resume. Once the stream is more than `catchup_lag_seconds` behind
    # the clock it is read at no more than `catchup_speed` times real time, so a replayed
    # backlog reaches the AppView and the matchers as a brisk stream rather than one burst.
    # 0 reads as fast as the socket delivers.
    catchup_lag_seconds: float = 5.0
    catchup_speed: float = 2.0

    # Attempts at pushing a hydrated batch to the stream before it counts as not egressed.
    egress_attempts: int = 3

    db_dir: str = "jetstream-messages"
    s3_bucket: str = "graze-turbo-01"
    s3_region: str = "us-east-1"
    debug: bool = False

    http_port: int = 5100

    external_hostname: str = "localhost:5100"

    redis_dsn: RedisDsn = RedisDsn("redis://valkey:6379/1?decode_responses=True")
    worker_id: str = "worker"

    statsd_host: str = "telegraf"
    statsd_port: int = 8125
    statsd_prefix: str = "aip"


SettingsAppKey: Final = web.AppKey("settings", Settings)
SessionAppKey: Final = web.AppKey("http_session", ClientSession)
RedisPoolAppKey: Final = web.AppKey("redis_pool", redis.ConnectionPool)
RedisClientAppKey: Final = web.AppKey("redis_client", redis.Redis)
TelegrafStatsdClientAppKey: Final = web.AppKey(
    "telegraf_statsd_client", TelegrafStatsdClient
)
