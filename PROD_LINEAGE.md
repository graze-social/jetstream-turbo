# What this branch is

The exact application source of the image production runs, taken out of the image itself.
Production's `jetstream-turbo` (EKS `graze-prod`, namespace `jetstream-turbo-main`) is not
built from `main`: it is an older code line plus a series of file overlays, and until this
branch none of it was in git.

The first commit is a byte-for-byte snapshot of `/app` (minus `.venv`) from

    graze.social/jetstream-turbo  (the production ECR repository, us-east-1)
      @sha256:eda5b5c87ee7aafa3ffae986d2aad36f80985a6cef7bbbecc60cd01f8798908a
      (tag public-appview-r1-on-d5978999, pushed 2026-12-01, in production until 2026-12-18 15:01Z)

Every later commit is one overlay. An overlay image is `FROM` the previous production digest
plus a `COPY` of the files that commit changed (see `overlay/`), so the diff of a commit is
exactly what that image changes in production.

Runtime the image carries (tests should use the same): Python 3.11, websockets 13.1,
redis 5.2.1, aiohttp 3.11.18, pydantic 2.11.3, pydantic-settings 2.9.1, atproto 0.0.69.

## Overlays on this branch

| commit | image tag | what it changes |
|---|---|---|
| snapshot | `public-appview-r1-on-d5978999` (`sha256:eda5b5c8…`) | nothing: what production ran from 2026-12-01 until 2026-12-18 15:01Z |
| reconnect + cursor | `20261218-reconnect-cursor-on-eda5b5c8` (`sha256:1357cfba30f09bf4cd8a2017abbc803b5c528c8427c1a61f101ad8508d2f27b6`), in production since 2026-12-18 15:01Z | `client.py`, `cursor.py` (new), `config.py`, `turbocharger.py` |

## Running the tests

The image carries websockets 13.1 under an `atproto` that asks for 15, so a normal resolve
cannot reproduce it. Install the image's package list without dependency resolution:

    uv venv --python 3.11 .venv
    VIRTUAL_ENV=.venv uv pip install --no-deps -r overlay/prod-requirements.txt
    VIRTUAL_ENV=.venv uv pip install pytest
    .venv/bin/python -m pytest tests -q

`overlay/prod-requirements.txt` is the `*.dist-info` list of `/app/.venv` in the base image.
