import hashlib
import json
from dataclasses import asdict

from warehouse.domain import BusinessError, StaleEvent, plan_changes
from warehouse.state_repository import PROJECTIONS, WRITE_EPOCH


def make_plan(event, store, offset, schema_id, version):
    plan = {"write_timestamp": WRITE_EPOCH + offset, "outcome": "applied", "reason": None,
            "error_code": None, "rows": [], "totals": []}
    event_id = str(event.event_id)
    timestamp = event.timestamp.isoformat()
    try:
        targets, previous, order = plan_changes(event, store)
    except StaleEvent as error:
        plan.update(outcome="stale", reason=str(error))
    except BusinessError as error:
        plan.update(outcome="dlq", reason=str(error), error_code=error.code)
    else:
        totals = {}
        for (product, zone), stock in targets.items():
            if product not in totals:
                totals[product] = list(store.product_totals(product))
                plan["rows"].append(["products", {"product_id": product}])
            current = previous[product, zone]
            totals[product][0] += stock.available - current.available
            totals[product][1] += stock.reserved - current.reserved
            record = dict(product_id=product, zone_id=zone, available_quantity=stock.available,
                          reserved_quantity=stock.reserved, general_reserved=stock.general_reserved,
                          last_event_timestamp=timestamp)
            plan["rows"].extend([table, record] for table in PROJECTIONS)
        plan["totals"] = [[product, *values] for product, values in totals.items()]
        if order:
            record = asdict(order)
            record.update(order_id=event.order_id, created_at=order.created_at.isoformat(),
                          completed_at=order.completed_at.isoformat() if order.completed_at else None)
            plan["rows"].append(["orders", record])
        if event.event_type == "PRODUCT_RECEIVED":
            plan["rows"].append(["receipts_by_product", dict(
                product_id=event.product_id, event_id=event_id, zone_id=event.zone_id,
                quantity=event.quantity, received_at=timestamp, supplier_id=event.supplier_id)])
    plan["rows"].append(["event_history", dict(event_id=event_id, event_type=event.event_type,
                         event_timestamp=timestamp, outcome=plan["outcome"], reason=plan["reason"],
                         schema_id=schema_id, schema_version=version, source_offset=offset,
                         supplier_id=event.supplier_id)])
    return plan


def resolve_plan(event_id, payload, store, offset, build, publish_error, checkpoint):
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=lambda value: value.isoformat())
    fingerprint = hashlib.sha256(encoded.encode()).hexdigest()
    journal = store.journal(event_id)
    if journal:
        if journal.fingerprint != fingerprint:
            raise BusinessError("EVENT_ID_REUSED", "event_id already belongs to a different payload")
        if journal.status == "COMPLETED":
            return "duplicate"
        plan = json.loads(journal.mutation_plan)
    else:
        plan = build()
        store.save_plan(event_id, fingerprint, plan, offset)

    if plan["rows"]:
        checkpoint("before_batch", event_id)
        store.apply(plan)
        checkpoint("after_batch", event_id)
    if plan["outcome"] == "dlq":
        publish_error(plan["error_code"], plan["reason"])
    store.complete(event_id)
    checkpoint("after_complete", event_id)
    return plan["outcome"]


def process(event, store, offset, schema_id, version, publish_error, checkpoint):
    return resolve_plan(
        event.event_id, event.model_dump(mode="json"), store, offset,
        lambda: make_plan(event, store, offset, schema_id, version), publish_error, checkpoint,
    )


def process_invalid(event_id, original, reason, store, offset, publish_error, checkpoint):
    # Keep a durable outcome for malformed business events carrying a valid UUID.
    plan = {"outcome": "dlq", "error_code": "VALIDATION_ERROR", "reason": reason, "rows": []}
    return resolve_plan(event_id, {"invalid": original}, store, offset, lambda: plan,
                        publish_error, checkpoint)
