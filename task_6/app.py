import base64
import json
import logging
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from events import BROKER, GROUP, TOPIC, TYPES, InvalidEvent, decode, encode, register_schemas
from storage import Store, connect, migrate

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("warehouse")
stopping = threading.Event()
processed = Counter("events_processed_total", "Successfully processed events", ["event_type"])
duration = Histogram("event_processing_duration_seconds", "Event processing time")
write_errors = Counter("cassandra_write_errors_total", "Failed Cassandra writes")
lag = Gauge("consumer_lag", "Latest offset minus committed offset", ["partition"])
for event_type in TYPES:
    processed.labels(event_type)


def kafka_consumer():
    return Consumer({
        "bootstrap.servers": BROKER, "group.id": GROUP,
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000,
    })


def kafka_producer():
    return Producer({"bootstrap.servers": BROKER, "acks": "all", "enable.idempotence": True})


def publish(producer, topic, key, value):
    delivered = []
    producer.produce(topic, key=key, value=value,
                     on_delivery=lambda error, message: delivered.append((error, message)))
    producer.flush(15)
    if not delivered:
        raise RuntimeError("Kafka delivery timeout")
    error, message = delivered[0]
    if error:
        raise KafkaException(error)
    return message


def update_lag():
    observer = kafka_consumer()
    try:
        while not stopping.is_set():
            try:
                metadata = observer.list_topics(TOPIC, timeout=3).topics[TOPIC]
                if metadata.error:
                    raise KafkaException(metadata.error)
                partitions = [TopicPartition(TOPIC, partition) for partition in metadata.partitions]
                for partition in observer.committed(partitions, timeout=3):
                    low, high = observer.get_watermark_offsets(partition, timeout=3, cached=False)
                    committed = partition.offset if partition.offset >= 0 else low
                    lag.labels(str(partition.partition)).set(max(0, high - committed))
            except Exception as error:
                log.warning("lag: %s", error)
            stopping.wait(5)
    finally:
        observer.close()


def consume(store):
    consumer = kafka_consumer()
    producer = kafka_producer()
    consumer.subscribe([TOPIC])
    try:
        while not stopping.is_set():
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                log.error("poll: %s", message.error())
                continue
            while not stopping.is_set():
                event = None
                started = time.monotonic()
                try:
                    try:
                        event, version = decode(message.value() or b"")
                        result = store.process(event)
                    except InvalidEvent as error:
                        envelope = {
                            "original_event": event,
                            "original_avro_base64": base64.b64encode(message.value() or b"").decode(),
                            "error_reason": str(error), "error_code": "VALIDATION_ERROR",
                            "failed_at": datetime.now(timezone.utc).isoformat(),
                            "kafka_metadata": {"topic": message.topic(), "partition": message.partition(),
                                               "offset": message.offset()},
                        }
                        publish(producer, TOPIC + "-dlq", message.key(), json.dumps(envelope).encode())
                        log.warning("DLQ event_id=%s event_type=%s partition=%s offset=%s reason=%s",
                                    (event or {}).get("event_id"), (event or {}).get("event_type"),
                                    message.partition(), message.offset(), error)
                    else:
                        if result == "processed":
                            processed.labels(event["event_type"]).inc()
                        log.info("event_id=%s event_type=%s partition=%s offset=%s schema_version=%s result=%s",
                                 event["event_id"], event["event_type"], message.partition(),
                                 message.offset(), version, result)
                    consumer.commit(message=message, asynchronous=False)
                    duration.observe(time.monotonic() - started)
                    break
                except Exception:
                    log.exception("retry partition=%s offset=%s", message.partition(), message.offset())
                    stopping.wait(2)
    finally:
        consumer.close()
        producer.flush(5)


def serve(mode, session=None, worker=None):
    producer = kafka_producer() if mode == "producer" else None
    admin = AdminClient({"bootstrap.servers": BROKER})

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status, value, content_type="application/json"):
            data = value if isinstance(value, bytes) else json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/metrics":
                self.reply(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif self.path == "/health":
                try:
                    if TOPIC not in admin.list_topics(timeout=3).topics:
                        raise RuntimeError("Kafka topic unavailable")
                    if session is not None:
                        if not worker.is_alive():
                            raise RuntimeError("Consumer is not running")
                        session.execute("SELECT product_id FROM warehouse.inventory_by_product "
                                        "WHERE product_id='__health__'")
                    self.reply(200, {"status": "ok"})
                except Exception as error:
                    self.reply(503, {"error": str(error)})
            else:
                self.reply(404, {"error": "Not found"})

        def do_POST(self):
            if mode != "producer" or self.path != "/events":
                self.reply(404, {"error": "Not found"})
                return
            try:
                event = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                if not isinstance(event, dict):
                    raise InvalidEvent("Expected an event object")
                version = event.pop("schema_version", 1)
                event, value = encode(event, version)
                message = publish(producer, TOPIC, event.get("order_id") or event.get("product_id"), value)
                self.reply(202, {"event_id": event["event_id"], "partition": message.partition(),
                                 "offset": message.offset(), "schema_version": version})
            except (InvalidEvent, ValueError, TypeError) as error:
                self.reply(400, {"error": str(error)})
            except Exception as error:
                self.reply(503, {"error": str(error)})

    server = ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    server.timeout = 1
    while not stopping.is_set():
        server.handle_request()
    server.server_close()


def initialize():
    admin = AdminClient({"bootstrap.servers": BROKER})
    for future in admin.create_topics([
        NewTopic(TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(TOPIC + "-dlq", num_partitions=3, replication_factor=1),
    ]).values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise
    cluster, session = connect()
    try:
        migrate(session)
        register_schemas()
    finally:
        cluster.shutdown()


def main():
    mode = sys.argv[1]
    if mode == "init":
        initialize()
        return
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.set())
    observer = threading.Thread(target=update_lag, daemon=True)
    observer.start()
    cluster = None
    worker = None
    session = None
    if mode == "consumer":
        cluster, session = connect()
        store = Store(session, write_errors.inc)
        store.recover()
        worker = threading.Thread(target=consume, args=(store,), daemon=True)
        worker.start()
    try:
        serve(mode, session, worker)
    finally:
        stopping.set()
        if worker:
            worker.join(25)
        observer.join(10)
        if cluster:
            cluster.shutdown()


if __name__ == "__main__":
    main()
