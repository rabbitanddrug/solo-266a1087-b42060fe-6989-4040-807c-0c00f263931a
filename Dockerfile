FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

ENV LAYER_REGISTRY_DATA_DIR=/data \
    SEED_SAMPLES=true \
    PYTHONUNBUFFERED=1

RUN useradd --uid 1000 --create-home registry \
 && mkdir -p /data \
 && chown -R registry:registry /data /app
USER registry

EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8000/healthz')"

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
