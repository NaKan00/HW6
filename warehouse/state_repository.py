import json
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, FallthroughRetryPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from warehouse.config import CASSANDRA, DC
from warehouse.domain import Order, Stock
from warehouse.monitoring import WRITES

# Reserved timestamp range for offset-derived warehouse mutations (microseconds).
WRITE_EPOCH = 1_700_000_000_000_000
PROJECTIONS = ("inventory_by_product_zone", "inventory_by_product", "inventory_by_zone")
STOCK_FIELDS = ("product_id", "zone_id", "available_quantity", "reserved_quantity",
                "general_reserved", "last_event_timestamp")
COLUMNS = {table: STOCK_FIELDS for table in PROJECTIONS}
COLUMNS.update({
    "products": ("product_id",),
    "orders": ("order_id", "status", "items", "created_at", "completed_at"),
    "event_history": ("event_id", "event_type", "event_timestamp", "outcome", "reason",
                      "schema_id", "schema_version", "source_offset", "supplier_id"),
    "receipts_by_product": ("product_id", "event_id", "zone_id", "quantity",
                            "received_at", "supplier_id"),
})
DATETIME_FIELDS = {"last_event_timestamp", "event_timestamp", "created_at", "completed_at", "received_at"}


def connect(keyspace="warehouse"):
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=DC),
        consistency_level=ConsistencyLevel.QUORUM,
        retry_policy=FallthroughRetryPolicy(),
        request_timeout=4,
    )
    cluster = Cluster(CASSANDRA, connect_timeout=4, control_connection_timeout=4,
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    try:
        return cluster, cluster.connect(keyspace)
    except Exception:
        cluster.shutdown()
        raise


def utc(value):
    return value.replace(tzinfo=timezone.utc) if value is not None else None


def migrate():
    cluster, session = connect(None)
    try:
        # The Compose init waits for native transport on all three nodes first.
        for _ in range(60):
            if sum(host.is_up and host.datacenter == DC for host in cluster.metadata.all_hosts()) == 3:
                break
            time.sleep(1)
        else:
            raise RuntimeError("Expected three live Cassandra nodes in datacenter1")
        for path in sorted(Path("cassandra/migrations").glob("*.cql")):
            for cql in filter(None, map(str.strip, path.read_text().split(";"))):
                if cql.startswith("ALTER TABLE"):
                    _, _, table, _, column, _ = cql.split()
                    _, name = table.split(".")
                    if session.execute(
                        "SELECT column_name FROM system_schema.columns WHERE keyspace_name=%s AND table_name=%s AND column_name=%s",
                        ("warehouse", name, column),
                    ).one():
                        continue
                session.execute(cql, timeout=25)
                if not cluster.control_connection.wait_for_schema_agreement():
                    raise RuntimeError(f"Schema agreement failed in {path.name}")
        for zone in ("ZONE-A", "ZONE-B", "ZONE-C"):
            session.execute("INSERT INTO warehouse.zones (zone_id, capacity) VALUES (%s, %s)",
                            (zone, 1_000_000))
    finally:
        cluster.shutdown()


class Repository:
    def __init__(self, session):
        self.session = session
        self.statements = {}

    def prepared(self, cql):
        if cql not in self.statements:
            self.statements[cql] = self.session.prepare(cql)
        return self.statements[cql]

    def query(self, cql, values):
        return self.session.execute(self.prepared(cql), values)

    def stock(self, product, zone):
        row = self.query("SELECT * FROM inventory_by_product_zone WHERE product_id=? AND zone_id=?",
                         (product, zone)).one()
        if row is None:
            return Stock()
        return Stock(row.available_quantity, row.reserved_quantity, row.general_reserved,
                     utc(row.last_event_timestamp))

    def product_totals(self, product):
        row = self.query("SELECT total_available,total_reserved FROM inventory_by_product WHERE product_id=? LIMIT 1",
                         (product,)).one()
        return (row.total_available, row.total_reserved) if row else (0, 0)

    def capacity(self, zone):
        row = self.query("SELECT capacity FROM zones WHERE zone_id=?", (zone,)).one()
        return row.capacity if row else None

    def zone_used(self, zone):
        rows = self.query("SELECT available_quantity,reserved_quantity FROM inventory_by_zone WHERE zone_id=?", (zone,))
        return sum(row.available_quantity + row.reserved_quantity for row in rows)

    def order(self, order_id):
        row = self.query("SELECT * FROM orders WHERE order_id=?", (order_id,)).one()
        if row:
            items = [dict(zip(("product_id", "zone_id", "quantity"), item)) for item in row.items]
            return Order(row.status, items, utc(row.created_at), utc(row.completed_at))
        return None

    def journal(self, event_id):
        return self.query("SELECT * FROM processed_events WHERE event_id=?", (event_id,)).one()

    def write(self, statement, values=None):
        try:
            self.session.execute(statement, values)
        except Exception:
            WRITES.inc()
            raise

    def save_plan(self, event_id, fingerprint, plan, offset):
        self.write(self.prepared("""INSERT INTO processed_events
                   (event_id,fingerprint,status,outcome,mutation_plan,source_offset) VALUES (?,?,?,?,?,?)"""),
                   (event_id, fingerprint, "PENDING", plan["outcome"], json.dumps(plan), offset))

    def complete(self, event_id):
        self.write(self.prepared("UPDATE processed_events SET status='COMPLETED' WHERE event_id=?"), (event_id,))

    def batch(self, plan):
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        timestamp = plan["write_timestamp"]
        for table, record in plan["rows"]:
            columns = COLUMNS[table]
            values = [self.bind_value(column, record[column]) for column in columns]
            markers = ",".join("?" for _ in columns)
            cql = f"INSERT INTO {table} ({','.join(columns)}) VALUES ({markers}) USING TIMESTAMP ?"
            batch.add(self.prepared(cql), (*values, timestamp))
        for product, available, reserved in plan["totals"]:
            batch.add(self.prepared("""UPDATE inventory_by_product USING TIMESTAMP ?
                       SET total_available=?, total_reserved=? WHERE product_id=?"""),
                      (timestamp, available, reserved, product))
        return batch

    @staticmethod
    def bind_value(column, value):
        if value is None:
            return None
        if column == "event_id":
            return UUID(value)
        if column in DATETIME_FIELDS:
            return datetime.fromisoformat(value)
        if column == "items":
            return [tuple(item[key] for key in ("product_id", "zone_id", "quantity")) for item in value]
        return value

    def apply(self, plan):
        self.write(self.batch(plan))

    def health(self):
        self.session.execute(SimpleStatement("SELECT capacity FROM zones WHERE zone_id='ZONE-A' LIMIT 1",
                                             consistency_level=ConsistencyLevel.QUORUM), timeout=2)
