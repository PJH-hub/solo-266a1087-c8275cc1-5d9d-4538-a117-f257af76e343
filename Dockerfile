# BSON 1.1 persistent archive API — standard-library-only Python service.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DATA_DIR=/data \
    HOST=0.0.0.0 \
    LISTEN_PORTS=8080

WORKDIR /app

# The runtime needs only the package; samples and tools are copied so the
# fixtures and self-test are available inside the image as well.
COPY bsonarchive ./bsonarchive
COPY tools ./tools
COPY samples ./samples
COPY README.md ./README.md

RUN mkdir -p /data

# Persistent volume mount point (see docker-compose.yml).
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=4s --start-period=8s --retries=12 \
    CMD ["python", "-c", "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3); sys.exit(0 if r.status == 200 else 1)"]

CMD ["python", "-m", "bsonarchive.server"]
