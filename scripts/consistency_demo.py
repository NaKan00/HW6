from common import check, event, expect_stock, inventory, process, rows, run, unique


def projections(product, expected):
    product_rows = rows("product", product)
    by_zone = {row["zone_id"]: row for row in product_rows}
    check(set(by_zone) == set(expected), f"Unexpected zones in product projection: {product_rows}")
    totals = tuple(map(sum, zip(*expected.values())))
    for zone, (available, reserved) in expected.items():
        local = expect_stock(product, available, reserved, zone)
        zone_rows = [row for row in rows("zone", zone) if row["product_id"] == product]
        check(len(zone_rows) == 1, f"Missing product in zone projection for {zone}")
        for projection in (zone_rows[0], by_zone[zone]):
            for name in ("available_quantity", "reserved_quantity", "general_reserved", "last_event_timestamp"):
                check(projection[name] == local[name], f"Projection differs for {product}/{zone}: {projection}")
        check((by_zone[zone]["total_available"], by_zone[zone]["total_reserved"]) == totals,
              f"Wrong product totals: {product_rows}")


def demo():
    product = unique("CONSISTENCY")
    process(inventory("PRODUCT_RECEIVED", product, 0, quantity=100))
    projections(product, {"ZONE-A": (100, 0)})
    process(event("PRODUCT_MOVED", 1, product_id=product, from_zone_id="ZONE-A",
                  to_zone_id="ZONE-B", quantity=20))
    projections(product, {"ZONE-A": (80, 0), "ZONE-B": (20, 0)})
    process(event("ORDER_CREATED", 2, order_id=unique("ORDER"), items=[
        dict(product_id=product, zone_id="ZONE-A", quantity=15),
        dict(product_id=product, zone_id="ZONE-B", quantity=5),
    ]))
    projections(product, {"ZONE-A": (65, 15), "ZONE-B": (15, 5)})


if __name__ == "__main__":
    run("Denormalized table consistency", demo)
