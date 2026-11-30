import argparse

import cassandra_failover_demo
import consistency_demo
import dlq_demo
import idempotency_demo
import monitoring_demo
import out_of_order_demo
import schema_evolution_demo
import warehouse_demo
from common import CONSUMER, WMS, health_status, run, wait_for


def main():
    parser = argparse.ArgumentParser(description="Verify the Smart Warehouse stack")
    parser.add_argument("--full", action="store_true", help="also stop and restore real infrastructure")
    args = parser.parse_args()
    for base in (WMS, CONSUMER):
        wait_for(f"{base}/health", lambda: health_status(base) == 200, timeout=300)

    run("Warehouse lifecycle", warehouse_demo.demo)
    run("Idempotency", idempotency_demo.demo)
    run("Denormalized table consistency", consistency_demo.demo)
    run("Out-of-order events", out_of_order_demo.demo)
    run("Dead Letter Queue", dlq_demo.demo)
    if args.full:
        run("Cassandra failover", cassandra_failover_demo.demo)
        run("Monitoring and consumer lag", monitoring_demo.demo)
    run("Schema Evolution", schema_evolution_demo.demo)


if __name__ == "__main__":
    main()
