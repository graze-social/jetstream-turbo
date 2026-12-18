# Overlay on the image production runs: the same image plus the files this commit changed.
# Build from the repository root, for linux/amd64. REGISTRY is the production ECR registry
# host (<account>.dkr.ecr.us-east-1.amazonaws.com); this repository is public, so it is passed
# in rather than written down:
#
#   docker build --platform linux/amd64 -f overlay/Dockerfile --build-arg REGISTRY=$REGISTRY \
#     -t $REGISTRY/graze.social/jetstream-turbo:20261218-reconnect-cursor-on-eda5b5c8 .
#
# The base is the digest jetstream-turbo-main runs today (tag public-appview-r1-on-d5978999).
ARG REGISTRY
FROM ${REGISTRY}/graze.social/jetstream-turbo@sha256:eda5b5c87ee7aafa3ffae986d2aad36f80985a6cef7bbbecc60cd01f8798908a

COPY src/social/graze/jetstream_turbo/app/client.py \
     src/social/graze/jetstream_turbo/app/cursor.py \
     src/social/graze/jetstream_turbo/app/config.py \
     src/social/graze/jetstream_turbo/app/turbocharger.py \
     /app/src/social/graze/jetstream_turbo/app/

# Fail the build, not the pod, if the overlay does not import against what the image carries
# (websockets 13.1's legacy client, redis 5.2.1, pydantic-settings 2.9.1).
RUN find /app/src -name __pycache__ -prune -exec rm -rf {} + \
 && cd /app && STREAM_NAME=hydrated_jetstream /app/.venv/bin/python -c "\
import websockets, redis; \
from social.graze.jetstream_turbo.app.client import JetstreamClient, IdleTimeout; \
from social.graze.jetstream_turbo.app.cursor import CursorStore, CursorTracker; \
from social.graze.jetstream_turbo.app.config import Settings; \
from social.graze.jetstream_turbo.app.turbocharger import TurboCharger, start_turbo_charger; \
s = Settings(); \
assert s.cursor_persist and s.cursor_key == 'jetstream_turbo:cursor', s; \
assert websockets.__version__ == '13.1' and redis.__version__ == '5.2.1', (websockets.__version__, redis.__version__); \
print('overlay imports ok')" \
 && find /app/src -name __pycache__ -prune -exec rm -rf {} +
