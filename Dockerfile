# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
# Base images are pinned by digest; Renovate bumps tag and digest together.
FROM docker.io/library/python:3.14-slim@sha256:9aaa474097d094040649f2162a627c0049b408f52138d980916788d80f04802f AS deps
COPY --from=ghcr.io/astral-sh/uv:0.13.15@sha256:9e1afff0fa28872489c48436636abdb8b81f1a7cb4ad2052e73cb28b834f0027 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /app
# Runtime dependencies exactly as locked in uv.lock (cairn-provider-sdk is the
# wheel from its GitHub release, checked against the locked hash).
COPY pyproject.toml uv.lock .python-version ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project

FROM docker.io/library/python:3.14-slim@sha256:9aaa474097d094040649f2162a627c0049b408f52138d980916788d80f04802f
RUN useradd --uid 10001 --user-group --no-create-home --home-dir /data --shell /usr/sbin/nologin cairn \
    && mkdir -p /data/garth && chown -R cairn: /data
WORKDIR /app
COPY --from=deps /opt/venv /opt/venv
# Worker package; the contract stubs come with the SDK in the venv.
COPY cairn_garmin ./cairn_garmin
# Release tag for the core compatibility check (core ADR 0005); CI passes the tag.
ARG VERSION=docker
RUN printf '%s\n' "$VERSION" > /app/cairn_garmin/RELEASE

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    CAIRN_GARTH_HOME=/data/garth

USER 10001
VOLUME ["/data"]
ENTRYPOINT ["python", "-m", "cairn_garmin.main"]
