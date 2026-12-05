# One multi-stage image for all Python services (simulator, processor, api,
# dispatcher). Each container picks its service with the command it runs, so
# the code shared through transit_common is always the same version.

# ---- build stage: compile wheels once, no compilers in the final image
FROM python:3.11-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r /tmp/requirements.txt

# ---- runtime stage
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/common
COPY --from=build /wheels /wheels
# OS security updates; pip and setuptools are not needed at run time and are
# removed so that the image scan does not report their vendored packages.
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir --no-index /wheels/* && rm -rf /wheels \
    && pip uninstall -y setuptools wheel \
    && python -m pip uninstall -y pip \
    && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app \
    && mkdir -p /data/spool && chown app /data/spool
WORKDIR /app
COPY common ./common
COPY services ./services
COPY dashboard ./dashboard
USER 10001
ENV DASHBOARD_DIR=/app/dashboard SPOOL_DIR=/data/spool
