ARG BUILD_FROM=ghcr.io/home-assistant/aarch64-base:3.21
FROM ${BUILD_FROM}

RUN apk add --no-cache nodejs npm \
  && mkdir -p /app \
  && cd /app \
  && npm install --omit=dev sunrun-node@2.1.0

COPY run.sh app.js /app/
RUN chmod 0755 /app/run.sh

CMD ["/app/run.sh"]
