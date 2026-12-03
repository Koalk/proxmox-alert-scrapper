# Car Alert scraper — Playwright/Chromium + built-in 02:00 scheduler.
# Config (with SMTP credentials) is mounted at runtime, never baked in.
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    TZ=Europe/London \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

RUN apt-get update \
 && apt-get install -y --no-install-recommends tzdata ca-certificates libatomic1 \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
 && playwright install --with-deps chromium \
 && rm -rf /var/lib/apt/lists/*

COPY main.py healthcheck.py ./
COPY scraper ./scraper
COPY assets ./assets
COPY docker/entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
CMD ["schedule"]
