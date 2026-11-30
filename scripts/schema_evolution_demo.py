from common import REGISTRY, SUBJECT, check, expect_stock, http, inspect, inventory
from common import process, rows, run, unique


def demo():
    subject = f"{REGISTRY}/subjects/{SUBJECT}/versions"
    versions = http(subject)
    check(versions == [1, 2], f"Unexpected versions: {versions}")
    ids = {version: http(f"{subject}/{version}")["id"] for version in versions}
    check(ids[1] != ids[2], f"Writer schema IDs must differ: {ids}")
    check(http(f"{REGISTRY}/config/{SUBJECT}")["compatibilityLevel"] == "BACKWARD",
          "Schema compatibility is not BACKWARD")

    product = unique("SCHEMA")
    for index, (version, quantity, supplier) in enumerate(((1, 10, None), (2, 20, "SUP-001"), (1, 30, None))):
        payload = inventory("PRODUCT_RECEIVED", product, index, quantity=quantity)
        if supplier:
            payload["supplier_id"] = supplier
        ack, history = process(payload, version)
        verify_wire = inspect("wire", ack["offset"])
        check(verify_wire == {"magic": 0, "schema_id": ids[version], "offset": ack["offset"]},
              f"Unexpected Confluent writer frame: {verify_wire}")
        check(history["schema_id"] == ids[version] and history["schema_version"] == version
              and history["supplier_id"] == supplier, f"Unexpected event history: {history}")
        receipt = rows("receipt", product, payload["event_id"])[0]
        check(receipt["supplier_id"] == supplier and receipt["quantity"] == quantity,
              f"Unexpected receipt: {receipt}")
        expect_stock(product, (10, 30, 60)[index])
    print(f"  BACKWARD compatibility, writer IDs V1={ids[1]}, V2={ids[2]}; frame order V1 -> V2 -> V1",
          flush=True)


if __name__ == "__main__":
    run("Schema Evolution", demo)
