import json
import os
import time
from datetime import datetime
from pathlib import Path

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from events import InvalidEvent, TYPES


def connect():
    profile = ExecutionProfile(
        consistency_level=ConsistencyLevel.QUORUM,
        serial_consistency_level=ConsistencyLevel.SERIAL,
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
        request_timeout=15,
    )
    cluster = Cluster(os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(","),
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4)
    return cluster, cluster.connect()


def migrate(session):
    for query in Path("migrations/001.cql").read_text().split(";"):
        if query.strip():
            session.execute(query)
    for query in Path("migrations/002.cql").read_text().split(";"):
        if not query.strip():
            continue
        table = query.split()[2].split(".")[1]
        column = session.execute(
            "SELECT column_name FROM system_schema.columns WHERE keyspace_name=%s "
            "AND table_name=%s AND column_name=%s", ("warehouse", table, "supplier_id")).one()
        if column is None:
            session.execute(query)


class Store:
    def __init__(self, session, write_error=lambda: None):
        self.session = session
        self.last_write = 0
        self.write_error = write_error

    def write(self, query, args=None):
        try:
            return self.session.execute(query, args)
        except Exception:
            self.write_error()
            raise

    def one(self, query, args):
        return self.session.execute(query, args).one()

    def replay(self, event_id, plan, stamp):
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for operation in plan:
            values = operation["values"]
            columns = ",".join(values)
            placeholders = ",".join(["%s"] * len(values))
            batch.add(SimpleStatement(
                f"INSERT INTO warehouse.{operation['table']} ({columns}) "
                f"VALUES ({placeholders}) USING TIMESTAMP %s"), tuple(values.values()) + (stamp,))
        batch.add(SimpleStatement(
            "INSERT INTO warehouse.processed_events (event_id) VALUES (%s) "
            "USING TIMESTAMP %s"), (event_id, stamp))
        self.write(batch)

    def recover(self):
        pending = self.one("SELECT * FROM warehouse.event_inflight WHERE slot=0", ())
        if pending:
            self.replay(pending.event_id, json.loads(pending.plan), pending.write_timestamp)
            self.write("DELETE FROM warehouse.event_inflight USING TIMESTAMP %s WHERE slot=0",
                       (pending.write_timestamp + 1,))
            self.last_write = max(self.last_write, pending.write_timestamp + 1)

    def process(self, event):
        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            raise InvalidEvent("event_id is required")
        self.recover()
        saved = self.one("SELECT * FROM warehouse.processed_events WHERE event_id=%s", (event_id,))
        if saved:
            return "duplicate"
        plan = self.plan(event)
        stamp = max(time.time_ns() // 1000, self.last_write + 1)
        self.last_write = stamp
        self.write(
            "INSERT INTO warehouse.event_inflight (slot, event_id, plan, write_timestamp) "
            "VALUES (0, %s, %s, %s) USING TIMESTAMP %s", (event_id, json.dumps(plan), stamp, stamp))
        self.recover()
        return "processed" if plan else "stale"

    def plan(self, event):
        kind = event.get("event_type")
        if kind not in TYPES:
            raise InvalidEvent("Unknown event_type")
        try:
            timestamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                raise ValueError("timezone is required")
            at = int(timestamp.timestamp() * 1_000_000)
        except (ValueError, KeyError, TypeError) as error:
            raise InvalidEvent(f"Invalid timestamp: {error}") from error

        def required(value, name):
            if not isinstance(value, str) or not value:
                raise InvalidEvent(f"{name} is required")
            return value

        def quantity(value, zero=False):
            if type(value) is not int or value < (0 if zero else 1):
                raise InvalidEvent(f"Invalid quantity: {value}")
            return value

        order = None
        order_id = None
        if kind.startswith("ORDER_"):
            order_id = required(event.get("order_id"), "order_id")
            order = self.one("SELECT * FROM warehouse.orders WHERE order_id=%s", (order_id,))
            if order and at <= order.last_event_at:
                return []
            if kind == "ORDER_CREATED":
                if order:
                    raise InvalidEvent("Order already exists")
                items = event.get("items")
                if not items:
                    raise InvalidEvent("Order must contain items")
            else:
                if not order or order.status != "CREATED":
                    raise InvalidEvent("Order must be CREATED before completion")
                items = json.loads(order.items)
        else:
            items = [{"product_id": event.get("product_id"), "zone_id": event.get("zone_id"),
                      "quantity": event.get("quantity")}]

        stocks = {}
        totals = {}
        stale = False

        def stock(product, zone):
            nonlocal stale
            required(product, "product_id")
            required(zone, "zone_id")
            key = (product, zone)
            if key not in stocks:
                row = self.one("SELECT * FROM warehouse.inventory_by_product_zone "
                               "WHERE product_id=%s AND zone_id=%s", key)
                stocks[key] = {
                    "product_id": product, "zone_id": zone,
                    "available_quantity": row.available_quantity if row else 0,
                    "reserved_quantity": row.reserved_quantity if row else 0,
                    "supplier_id": row.supplier_id if row else None, "last_event_at": at,
                }
                if row and at <= row.last_event_at:
                    stale = True
            if product not in totals:
                row = self.one("SELECT * FROM warehouse.inventory_by_product WHERE product_id=%s", (product,))
                totals[product] = {
                    "product_id": product, "total_available": row.total_available if row else 0,
                    "total_reserved": row.total_reserved if row else 0,
                }
            return stocks[key]

        def change(product, zone, available, reserved):
            row = stock(product, zone)
            row["available_quantity"] += available
            row["reserved_quantity"] += reserved
            totals[product]["total_available"] += available
            totals[product]["total_reserved"] += reserved

        for item in items:
            product, zone = item.get("product_id"), item.get("zone_id")
            row = stock(product, zone)
            if kind == "INVENTORY_COUNTED":
                count = quantity(event.get("counted_quantity"), zero=True)
                change(product, zone, count - row["available_quantity"], 0)
                continue
            amount = quantity(item.get("quantity"))
            if kind == "PRODUCT_RECEIVED":
                change(product, zone, amount, 0)
                row["supplier_id"] = event.get("supplier_id")
            elif kind == "PRODUCT_SHIPPED":
                change(product, zone, -amount, 0)
            elif kind == "PRODUCT_MOVED":
                target = required(event.get("to_zone_id"), "to_zone_id")
                if target == zone:
                    raise InvalidEvent("Source and target zones must differ")
                change(product, zone, -amount, 0)
                change(product, target, amount, 0)
            elif kind in ("PRODUCT_RESERVED", "ORDER_CREATED"):
                change(product, zone, -amount, amount)
            elif kind == "PRODUCT_RELEASED":
                change(product, zone, amount, -amount)
            elif kind == "ORDER_COMPLETED":
                change(product, zone, 0, -amount)

        if stale:
            return []
        for row in stocks.values():
            if row["available_quantity"] < 0 or row["reserved_quantity"] < 0:
                raise InvalidEvent("Insufficient available or reserved quantity")
        plan = []
        for row in stocks.values():
            for table in ("inventory_by_product_zone", "inventory_by_zone"):
                plan.append({"table": table, "values": row})
        plan.extend({"table": "inventory_by_product", "values": row} for row in totals.values())
        if order_id:
            plan.append({"table": "orders", "values": {
                "order_id": order_id, "status": "CREATED" if kind == "ORDER_CREATED" else "COMPLETED",
                "items": json.dumps(items), "last_event_at": at,
            }})
        return plan
