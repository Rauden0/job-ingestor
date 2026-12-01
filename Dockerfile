# python:3.12-slim
FROM python:3.12-slim@sha256:191083cdf6c7bda8c76158983163ead5d5cf7b77cf3033e805bb0f5296f51b4b

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONPATH=/app/src
WORKDIR /app

RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app

# Every dependency pinned with its hash (deploy/lock.sh). The project itself is not installed:
# it runs from /app/src, so no unpinned build backend runs; `job-ingestor` is a thin wrapper.
COPY requirements.lock ./
RUN pip install --require-hashes --no-deps -r requirements.lock \
    && printf '#!/bin/sh\nexec python -m job_ingestor "$@"\n' \
        > /usr/local/bin/job-ingestor \
    && chmod 755 /usr/local/bin/job-ingestor

COPY src ./src
COPY alembic.ini sources.yaml ./
COPY alembic ./alembic

USER app
CMD ["job-ingestor", "api"]
