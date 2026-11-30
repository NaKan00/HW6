from common import check, event, expect_stock, inventory, process, rows, run, unique


def demo():
    product, second = unique("WAREHOUSE"), unique("SECOND")
    order = unique("ORDER")
    process(inventory("PRODUCT_RECEIVED", product, 0, quantity=100))
    expect_stock(product, 100)
    process(inventory("PRODUCT_RESERVED", product, 1, quantity=30))
    expect_stock(product, 70, 30)
    process(event("PRODUCT_MOVED", 2, product_id=product, from_zone_id="ZONE-A",
                  to_zone_id="ZONE-B", quantity=20))
    expect_stock(product, 50, 30)
    expect_stock(product, 20, zone="ZONE-B")
    process(inventory("PRODUCT_SHIPPED", product, 3, quantity=10))
    expect_stock(product, 40, 30)
    process(inventory("PRODUCT_RECEIVED", second, 4, zone="ZONE-B", quantity=9))
    items = [dict(product_id=product, zone_id="ZONE-A", quantity=15),
             dict(product_id=second, zone_id="ZONE-B", quantity=4)]
    process(event("ORDER_CREATED", 5, order_id=order, items=items))
    expect_stock(product, 25, 45)
    expect_stock(second, 5, 4, zone="ZONE-B")
    created = rows("order", order)[0]
    check(created["status"] == "CREATED" and len(created["items"]) == 2, f"Unexpected order: {created}")
    process(event("ORDER_COMPLETED", 6, order_id=order))
    expect_stock(product, 25, 30)
    expect_stock(second, 5, zone="ZONE-B")
    completed = rows("order", order)[0]
    check(completed["status"] == "COMPLETED" and completed["completed_at"], f"Unexpected order: {completed}")
    process(inventory("PRODUCT_RELEASED", product, 7, quantity=10))
    expect_stock(product, 35, 20)
    process(inventory("INVENTORY_COUNTED", product, 8, counted_quantity=0))
    expect_stock(product, 0, 20)


if __name__ == "__main__":
    run("Warehouse lifecycle", demo)
