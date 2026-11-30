from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from warehouse.kafka import admin_client
from warehouse.monitoring import LAG, refresh_lag

app = FastAPI(title="Independent Kafka Lag Exporter")
admin = admin_client()


@app.get("/health")
def health():
    try:
        refresh_lag(admin)
    except Exception:
        return JSONResponse({"status": "unavailable"}, status_code=503)
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    try:
        refresh_lag(admin)
    except Exception:
        return Response(status_code=503)
    return Response(generate_latest(LAG), media_type=CONTENT_TYPE_LATEST)
