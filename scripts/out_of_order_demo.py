from common import check, expect_stock, inventory, process, rows, run, unique


def demo():
    product = unique("LATE")
    process(inventory("PRODUCT_RECEIVED", product, 0, quantity=100))
    expect_stock(product, 100)
    process(inventory("PRODUCT_SHIPPED", product, 5, quantity=20))
    expected = expect_stock(product, 80)
    stale = inventory("PRODUCT_RECEIVED", product, 2, quantity=50)
    _, history = process(stale, outcome="stale")
    check("newer timestamp" in history["reason"], f"Stale reason missing: {history}")
    check(rows("journal", stale["event_id"])[0]["status"] == "COMPLETED", "Stale audit not durable")
    check(expect_stock(product, 80) == expected, "Stale update changed inventory")


if __name__ == "__main__":
    run("Out-of-order events", demo)
