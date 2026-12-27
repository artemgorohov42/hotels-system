# One code base, two images: `web` (API, gateways, background processes, coordinators) and
# `dpc` (the same package plus Ray and PyArrow). Ray requires identical Python and library
# versions in the client and the cluster, so `api` and the Ray nodes run the same image.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim AS base
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/srv \
    PATH="/srv/.venv/bin:$PATH"
WORKDIR /srv
RUN mkdir -p /data /faults
# Dependencies first: this layer is rebuilt only when the lock file changes.
COPY pyproject.toml uv.lock ./

FROM base AS web
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-default-groups
COPY hotels ./hotels

FROM base AS dpc-deps
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-default-groups --group dpc

FROM dpc-deps AS dpc
COPY hotels ./hotels

FROM dpc-deps AS test
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --group dpc --group dev
COPY hotels ./hotels
COPY tests ./tests
CMD ["sh", "-c", "ruff check . && ruff format --check . && pytest -q"]
