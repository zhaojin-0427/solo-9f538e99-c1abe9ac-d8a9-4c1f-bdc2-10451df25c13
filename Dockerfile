FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    LANG=C.UTF-8

WORKDIR /app

# Only the standard library is used: no pip dependencies and no network needed
# at build time beyond the base image.
COPY gsb ./gsb
COPY gateway ./gateway
COPY nodes ./nodes

RUN useradd --create-home --uid 10001 gsb && \
    mkdir -p /data/volume /data/nodes && \
    chown -R gsb:gsb /data

USER gsb

EXPOSE 8080 8081

# Default command runs the gateway; the compose nodes service overrides this.
CMD ["python", "-m", "gateway.server"]
