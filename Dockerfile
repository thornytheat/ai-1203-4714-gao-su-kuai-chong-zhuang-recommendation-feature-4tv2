FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    EV_CHARGER_DATA_DIR=/app/data \
    EV_CHARGER_CONFIG_DIR=/app/configs \
    EV_CHARGER_HOST=0.0.0.0 \
    EV_CHARGER_PORT=8000

WORKDIR /app

COPY src ./src
COPY configs ./configs
COPY sample_data ./sample_data
COPY tests ./tests
COPY pyproject.toml ./pyproject.toml
COPY requirements.txt ./requirements.txt
COPY README.md ./README.md

RUN mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)" || exit 1

CMD ["python3", "-m", "ev_charger_features", "serve", "--host", "0.0.0.0", "--port", "8000", "--bootstrap-sample"]
