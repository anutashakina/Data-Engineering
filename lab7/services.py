import json
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer

from .backend import MODEL, infer
from .storage import append, catalog

BROKER = "127.0.0.1:19092"
CONFIG = {"bootstrap.servers": BROKER}
SOURCE = "vacancies"
ANSWERS = "answers"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def send(client, topic, row):
    errors = []

    def delivered(error, message):
        if error:
            errors.append(error)

    client.produce(topic, key=str(row["vacancy_id"]), value=json.dumps(row, ensure_ascii=False),
                   on_delivery=delivered)
    if client.flush(30) or errors:
        raise RuntimeError(f"Нет подтверждения записи в {topic}: {errors}")


def producer(batch, path):
    client = Producer({**CONFIG, "enable.idempotence": True})
    with path.open("w", encoding="utf-8", buffering=1) as log:
        for index, row in enumerate(batch):
            sent = now()
            send(client, SOURCE, dict(row, sent_at=sent))
            print(sent, index, row["vacancy_id"], file=log)


def reader(topic, group, start):
    client = Consumer({**CONFIG, "group.id": group, "enable.auto.commit": False,
                       "enable.auto.offset.store": False, "auto.offset.reset": "error",
                       "session.timeout.ms": 10000, "heartbeat.interval.ms": 3000})

    def assign(consumer, partitions):
        offsets = consumer.committed(partitions, timeout=15)
        for part in offsets:
            # Only a new group starts at the boundary of this run.
            if part.offset < 0:
                part.offset = start
        consumer.assign(offsets)

    client.subscribe([topic], on_assign=assign)
    return client


def receive(client):
    while True:
        message = client.poll(1)
        if message is not None:
            if message.error():
                raise KafkaException(message.error())
            return message, json.loads(message.value())


def commit(client, message):
    for part in client.commit(message=message, asynchronous=False):
        if part.error:
            raise KafkaException(part.error)


def decision(group, start, count, path):
    client = reader(SOURCE, group, start)
    writer = Producer({**CONFIG, "enable.idempotence": True})
    try:
        with path.open("w", encoding="utf-8", buffering=1) as log:
            while True:
                message, row = receive(client)
                print(now(), "read", message.offset(), row["vacancy_id"], file=log)
                grade, mode = infer(row)
                answer = dict(vacancy_id=row["vacancy_id"], grade=grade, work_format=mode,
                              model=MODEL, answered_at=now())
                send(writer, ANSWERS, answer)
                commit(client, message)
                print(now(), "committed", message.offset()+1, row["vacancy_id"], file=log)
                if message.offset()+1 == start + count:
                    break
    finally:
        client.close()


def sink(group, start, table_name, ids, path):
    db = catalog()
    table = db.load_table(table_name)
    seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    client = reader(ANSWERS, group, start)
    try:
        with path.open("a", encoding="utf-8", buffering=1) as log:
            pending = {}
            while seen != ids:
                message, row = receive(client)
                key = row["vacancy_id"]
                if key not in ids:
                    raise ValueError(f"Посторонний ID {key}")
                # Replays between publish and commit must not create duplicate rows.
                if key not in seen:
                    pending.setdefault(key, row)
                if len(pending) >= 5 or len(seen) + len(pending) == len(ids):
                    append(table, list(pending.values()))
                    seen.update(pending)
                    pending.clear()
                    commit(client, message)
                    print(now(), message.offset()+1, len(seen), file=log)
    finally:
        client.close()
        db.engine.dispose()
