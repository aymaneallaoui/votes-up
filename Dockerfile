FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=Africa/Casablanca \
    DATA_DIR=/data

WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 votes \
    && mkdir -p /data \
    && chown -R votes:votes /data /app

COPY vote.py proxies.free.txt /app/
USER votes
VOLUME ["/data"]
HEALTHCHECK --interval=60s --timeout=10s --start-period=30s --retries=3 CMD ["python3", "vote.py", "health"]
CMD ["python3", "vote.py", "run"]
