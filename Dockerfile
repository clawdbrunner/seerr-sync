FROM python:3.13-alpine

LABEL maintainer="clawdbrunner" \
      org.opencontainers.image.source="https://github.com/clawdbrunner/seerr-sync"

RUN addgroup -g 1000 appuser && \
    adduser -u 1000 -G appuser -s /bin/sh -D appuser

RUN mkdir /app && \
    mkdir /config && \
    chown appuser:appuser /config

COPY --chown=appuser:appuser seerr_sync.py /app/seerr_sync.py

VOLUME /config

ENV SEERR_SYNC_CONFIG=/config/seerr_sync_config.json \
    SEERR_SYNC_STATE=/config/seerr_sync_state.json \
    PYTHONUNBUFFERED=1

USER appuser

ENTRYPOINT ["python3", "/app/seerr_sync.py"]
