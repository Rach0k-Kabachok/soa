import io
import json
import os
import struct
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from uuid import uuid4

import requests
from fastavro import parse_schema, schemaless_reader, schemaless_writer

BROKER = os.getenv("KAFKA_BROKERS", "kafka:9092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = "warehouse-events"
GROUP = "warehouse-state-consumer"
SUBJECT = TOPIC + "-value"
TYPES = {
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
}


class InvalidEvent(ValueError):
    pass


def registry(method, path, **kwargs):
    response = requests.request(method, REGISTRY + path, timeout=10, **kwargs)
    response.raise_for_status()
    return response.json()


@lru_cache(maxsize=2)
def writer(version):
    result = registry("GET", f"/subjects/{SUBJECT}/versions/{version}")
    return result["id"], parse_schema(json.loads(result["schema"]))


@lru_cache(maxsize=32)
def reader(schema_id):
    try:
        result = registry("GET", f"/schemas/ids/{schema_id}")
    except requests.HTTPError as error:
        if error.response.status_code == 404:
            raise InvalidEvent(f"Unknown schema ID: {schema_id}") from error
        raise
    schema = json.loads(result["schema"])
    if not isinstance(schema, dict) or schema.get("name") != "WarehouseEvent":
        raise InvalidEvent("Expected WarehouseEvent schema")
    return parse_schema(schema)


def encode(event, version):
    if version not in (1, 2):
        raise InvalidEvent("schema_version must be 1 or 2")
    event = dict(event)
    event.setdefault("event_id", str(uuid4()))
    event.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    if version == 1 and event.get("supplier_id") is not None:
        raise InvalidEvent("supplier_id requires schema_version=2")
    schema_id, schema = writer(version)
    output = io.BytesIO(struct.pack(">bI", 0, schema_id))
    output.seek(5)
    try:
        schemaless_writer(output, schema, event)
    except (ValueError, TypeError) as error:
        raise InvalidEvent(str(error)) from error
    return event, output.getvalue()


def decode(data):
    if len(data) < 5 or data[0] != 0:
        raise InvalidEvent("Invalid Confluent Avro frame")
    schema = reader(struct.unpack(">I", data[1:5])[0])
    try:
        event = schemaless_reader(io.BytesIO(data[5:]), schema)
    except (ValueError, TypeError, EOFError, IndexError) as error:
        raise InvalidEvent(f"Invalid Avro: {error}") from error
    fields = {field["name"] for field in schema["fields"]}
    if "supplier_id" in fields:
        version = 2
    else:
        version = 1
        event["supplier_id"] = None
    return event, version


def register_schemas():
    registry("PUT", f"/config/{SUBJECT}", json={"compatibility": "BACKWARD"})
    for version in (1, 2):
        schema = Path(f"schemas/event-v{version}.avsc").read_text()
        if version == 2:
            result = registry("POST", f"/compatibility/subjects/{SUBJECT}/versions/latest",
                              json={"schema": schema})
            if not result["is_compatible"]:
                raise RuntimeError("V2 is not backward compatible")
        registry("POST", f"/subjects/{SUBJECT}/versions", json={"schema": schema})
