# PublishDB multi-station service image.
# Build from the repository root:
#   docker build -f deploy/Dockerfile -t publishdb:latest .
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# The runtime needs only the standard library and the tinydb package itself.
COPY tinydb /app/tinydb
COPY deploy /app/deploy

RUN useradd --create-home --uid 10001 publish \
    && mkdir -p /data /etc/publish \
    && chown -R publish:publish /data /etc/publish /app

USER publish
EXPOSE 8080

# Default command serves one site from /etc/publish/config.json; compose and
# the load/migration one-shots override the command.
ENTRYPOINT ["python", "-m", "tinydb.service"]
CMD ["--config", "/etc/publish/config.json"]
