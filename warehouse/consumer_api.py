import logging
from contextlib import asynccontextmanager
from threading import Event, Thread

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from warehouse.consumer import run
from warehouse.kafka import admin_client, require_topic
from warehouse.models import Kind
from warehouse.monitoring import EVENTS, refresh_lag
from warehouse.state_repository import Repository, connect

log = logging.getLogger("uvicorn.error")


@asynccontextmanager
async def lifespan(app):
    cluster, session = connect()
    stop = Event()
    try:
        app.state.store = Repository(session)
        app.state.admin = admin_client()
        app.state.worker = Thread(target=run, args=(app.state.store, stop), daemon=True)
        for kind in Kind:
            EVENTS.labels(kind)
        app.state.worker.start()
        yield
    finally:
        stop.set()
        app.state.worker.join(timeout=12)
        cluster.shutdown()


app = FastAPI(title="Warehouse State Consumer", lifespan=lifespan)


@app.get("/health")
def health(request: Request):
    state = request.app.state
    try:
        if not state.worker.is_alive():
            raise RuntimeError("Consumer worker is offline")
        require_topic(state.admin)
        state.store.health()
    except Exception as error:
        log.warning("Not ready: %s", error)
        return JSONResponse({"status": "unavailable"}, status_code=503)
    return {"status": "ok"}


@app.get("/metrics")
def metrics(request: Request):
    try:
        refresh_lag(request.app.state.admin)
    except Exception as error:
        log.warning("Could not refresh local lag sample: %s", error)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
