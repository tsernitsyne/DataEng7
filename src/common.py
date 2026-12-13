import json
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[1]
BROKER = "127.0.0.1:19092"
DECISION_GROUP = "php-decision-v1"
SINK_GROUP = "php-iceberg-v1"
VALIDATORS = {
    topic: Draft202012Validator(
        json.loads((ROOT / "schemas" / f"{topic}.json").read_text(encoding="utf-8")),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )
    for topic in ("vacancies", "answers")
}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def event(kind, **fields):
    print(json.dumps({"timestamp": now(), "event": kind, **fields}, ensure_ascii=False), flush=True)


def read_batch(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def producer(broker):
    return Producer({"bootstrap.servers": broker, "enable.idempotence": True,
                     "message.timeout.ms": 30000})


def consumer(broker, group):
    return Consumer({"bootstrap.servers": broker, "group.id": group,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "enable.auto.offset.store": False, "max.poll.interval.ms": 900000})


def send(client, topic, row):
    VALIDATORS[topic].validate(row)
    receipts = []
    client.produce(topic, key=str(row["vacancy_id"]).encode(),
                   value=json.dumps(row, ensure_ascii=False).encode("utf-8"),
                   on_delivery=lambda error, msg: receipts.append((error, msg)))
    if client.flush(35) or len(receipts) != 1:
        raise TimeoutError(f"Kafka did not acknowledge a message in {topic}")
    error, msg = receipts[0]
    if error is not None:
        raise KafkaException(error)
    return msg.offset()


def receive(client, timeout=1):
    msg = client.poll(timeout)
    if msg is None:
        return None, None
    if msg.error():
        raise KafkaException(msg.error())
    row = json.loads(msg.value())
    VALIDATORS[msg.topic()].validate(row)
    return msg, row


def commit(client, msg):
    offsets = client.commit(message=msg, asynchronous=False)
    for partition in offsets:
        if partition.error:
            raise KafkaException(partition.error)
