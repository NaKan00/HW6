import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from warehouse.config import KEY, TOPIC
from warehouse.kafka import Publisher, admin_client, require_topic
from warehouse.models import Event, Identifier
from warehouse.wire import Registry

log = logging.getLogger("uvicorn.error")


@asynccontextmanager
async def lifespan(app):
    app.state.registry = Registry()
    app.state.registry.load()
    app.state.publisher = Publisher()
    app.state.admin = admin_client()
    try:
        yield
    finally:
        app.state.registry.http.close()


app = FastAPI(title="Warehouse Management Service", lifespan=lifespan)


@app.get("/health")
def health(request: Request):
    try:
        require_topic(request.app.state.admin)
        request.app.state.registry.request("GET", "/subjects")
    except Exception:
        return JSONResponse({"status": "unavailable"}, status_code=503)
    return {"status": "ok"}


def publish(request, record, version):
    state = request.app.state
    body = state.registry.encode(record, version)
    try:
        message = state.publisher.send(TOPIC, KEY, body)
    except Exception as error:
        log.warning("Kafka publication unconfirmed event_id=%s: %s", record["event_id"], error)
        raise HTTPException(503, "Kafka publication unconfirmed; retry with the same event_id and payload") from error
    log.info("event_id=%s event_type=%s partition=%s offset=%s result=published",
             record["event_id"], record["event_type"], message.partition(), message.offset())
    return {"event_id": record["event_id"], "event_type": record["event_type"],
            "partition": message.partition(), "offset": message.offset(), "schema_version": version,
            "schema_id": state.registry.by_version[version][0], "status": "published"}


def submit(request, event, version):
    if version == 1 and event.supplier_id is not None:
        raise HTTPException(422, "supplier_id requires V2")
    record = event.model_dump(mode="python")
    record["event_id"] = str(event.event_id)
    if version == 1:
        del record["supplier_id"]
    return publish(request, record, version)


@app.post("/events", status_code=202)
@app.post("/events/v2", status_code=202)
def events_v2(event: Event, request: Request):
    return submit(request, event, 2)


@app.post("/events/v1", status_code=202)
def events_v1(event: Event, request: Request):
    return submit(request, event, 1)


@app.post("/generator/demo", status_code=202)
def generator(request: Request):
    product = f"DEMO-{uuid4().hex[:12]}"
    replies = []
    stamp = datetime.now(timezone.utc)
    for kind, quantity in (("PRODUCT_RECEIVED", 100), ("PRODUCT_RESERVED", 30), ("PRODUCT_SHIPPED", 10)):
        replies.append(submit(request, Event(event_type=kind, product_id=product, zone_id="ZONE-A",
                                             quantity=quantity, timestamp=stamp), 2))
    return {"product_id": product, "events": replies}


@app.post("/demo/invalid-shipment", status_code=202)
def invalid_shipment(request: Request, event_id: UUID, product_id: Identifier):
    if os.getenv("ENABLE_WAREHOUSE_DEMOS") != "1":
        raise HTTPException(404)
    event = Event(event_id=event_id, event_type="PRODUCT_SHIPPED", product_id=product_id,
                  zone_id="ZONE-A", quantity=5)
    record = event.model_dump(mode="python")
    record.update(event_id=str(event.event_id), quantity=-5)
    return publish(request, record, 2)
