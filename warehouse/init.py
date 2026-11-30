import sys

from warehouse.kafka import admin_client, init_topics
from warehouse.state_repository import migrate
from warehouse.wire import Registry

if __name__ == "__main__":
    match sys.argv[1]:
        case "kafka":
            init_topics(admin_client())
        case "schemas":
            Registry().register()
        case "cassandra":
            migrate()
        case name:
            raise SystemExit(f"Unknown initialization task: {name}")
