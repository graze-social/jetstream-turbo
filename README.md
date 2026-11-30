# jetstream-turbo
![Image from 391 Vol 1– 19 by Francis Picabia, https://archive.org/details/391-vol-1-19/page/n24/mode/1up](./jetstream-turbo.png)
Turbocharged Jetstream messages - hydrates referenced objects, stores to SQLite, punches up to S3 for long term storage.

## Scratch

1. `docker compose build && docker compose up`
2. `docker exec -it jetstream_turbo_service bash`
3. `pdm run turbocharger`

## Hydration

Profiles (`app.bsky.actor.getProfiles`) and posts (`app.bsky.feed.getPosts`) are fetched, 25 per call, from the public Bluesky AppView without authentication. No account credentials are loaded or used, and startup makes no call to the Graze API.

- `PUBLIC_APPVIEW_URL` -- AppView base URL (default `https://public.api.bsky.app`).
- `HYDRATION_CONCURRENCY` -- batches hydrated at once (default 16). This is the knob for load on the AppView.
- `APPVIEW_MAX_ATTEMPTS`, `APPVIEW_BACKOFF_CAP_SECONDS`, `APPVIEW_MAX_RETRY_AFTER_SECONDS` -- 429, 5xx and network failures are retried with exponential backoff and jitter, waiting at least what `Retry-After` / `ratelimit-reset` asks (bounded). When attempts run out, the affected records are still emitted, with that metadata left empty.

Because requests are unauthenticated, `viewer` fields on hydrated profiles and posts are absent or empty. In particular `hydrated_metadata.user.viewer.known_followers.count` is no longer populated.

Metrics (Prometheus, `METRICS_PORT`): `jetstream_turbo_appview_requests_total{endpoint,status_class}` (every attempt, so its rate is the call rate the AppView sees), `jetstream_turbo_appview_rate_limited_total{endpoint}`, `jetstream_turbo_appview_retries_total{endpoint}`, `jetstream_turbo_appview_failures_total{endpoint}`.
