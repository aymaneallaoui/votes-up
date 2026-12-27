FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=Africa/Casablanca \
    DATA_DIR=/data \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata xvfb xauth fonts-dejavu-core libatomic1 \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir playwright==1.66.1 \
    && playwright install --with-deps chromium \
    && chmod -R a+rX /ms-playwright \
    && useradd -r -u 10001 votes \
    && mkdir -p /data \
    && chown -R votes:votes /data /app

COPY vote.py proxies.free.txt /app/
USER votes
VOLUME ["/data"]
HEALTHCHECK --interval=60s --timeout=10s --start-period=30s --retries=3 CMD ["python3", "vote.py", "health"]
CMD ["xvfb-run", "-a", "-s", "-screen 0 1280x900x24", "python3", "vote.py", "run"]
