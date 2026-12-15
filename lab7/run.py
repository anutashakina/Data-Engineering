import csv
import json
import subprocess
import time
from datetime import datetime
from multiprocessing import Process

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from .backend import DELAY, MODEL
from .services import ANSWERS, CONFIG, SOURCE, decision, now, producer, sink
from .storage import LAB, RESULT, catalog, create_answers, prepare, verify


def wait_for_partition(admin, name):
    # Creation can be acknowledged before the broker publishes the leader.
    deadline = time.monotonic() + 30
    while True:
        info = admin.list_topics(timeout=5).topics.get(name)
        if info is None:
            reason = "топик ещё не виден"
        elif info.error:
            reason = str(info.error)
        elif len(info.partitions) > 1:
            raise RuntimeError(f"{name}: ожидалась 1 партиция, получено {len(info.partitions)}")
        elif 0 not in info.partitions:
            reason = "нет метаданных партиции 0"
        else:
            part = info.partitions[0]
            if not part.error and part.leader >= 0:
                return
            reason = str(part.error or "лидер партиции 0 не назначен")
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{name} не готов через 30 с: {reason}")
        time.sleep(0.5)


def topics(observer):
    admin = AdminClient(CONFIG)
    existing = admin.list_topics(timeout=15).topics
    new = [NewTopic(name, num_partitions=1, replication_factor=1)
           for name in (SOURCE, ANSWERS) if name not in existing]
    if new:
        for future in admin.create_topics(new).values():
            future.result(timeout=30)
    starts = {}
    for name in (SOURCE, ANSWERS):
        wait_for_partition(admin, name)
        starts[name] = observer.get_watermark_offsets(TopicPartition(name, 0), timeout=15)[1]
    return starts


def group_log(group, path):
    command = ["docker", "compose", "-f", str(LAB / "compose.yaml"), "exec", "-T", "kafka",
               "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
               "--describe", "--group", group]
    with path.open("a", encoding="utf-8") as log:
        print(now(), group, file=log, flush=True)
        try:
            subprocess.run(command, stdout=log, stderr=log, timeout=25, check=True)
        except (OSError, subprocess.SubprocessError) as error:
            print(error, file=log)


def stream(db, observer, run, out, starts, batch):
    ids = {row["vacancy_id"] for row in batch}
    count = len(ids)
    table = "gold.answers_" + run
    create_answers(db, table)
    group = "decision-" + run
    base = starts[SOURCE]
    tp = TopicPartition(SOURCE, 0)
    print(f"{table} {group} starts={starts} model={MODEL} delay={DELAY}", flush=True)
    producer(batch, out / "producer.log")
    end = observer.get_watermark_offsets(tp, timeout=15)[1]
    if end - base != count:
        raise RuntimeError("Неверное количество сообщений в vacancies")

    def worker(filename):
        return Process(target=decision, args=(group, base, count, out / filename))

    receiver = Process(target=sink, args=("sink-" + run, starts[ANSWERS], table, ids, out / "sink.log"))
    model = worker("decision.log")
    started = time.monotonic()
    pause = 0
    stopped_at = None
    receiver.start()
    try:
        model.start()
        with (out / "metrics.csv").open("w", newline="", encoding="utf-8", buffering=1) as stream:
            log = csv.writer(stream)
            log.writerow(["time", "state", "end_offset", "committed", "lag", "iceberg_rows",
                          "remaining_to_iceberg", "active_per_min"])
            last = -10
            while True:
                elapsed = time.monotonic() - started
                if elapsed > 900 or model.exitcode not in (0, None) or receiver.exitcode not in (0, None):
                    raise RuntimeError(f"Таймаут или сбой: decision={model.exitcode}, sink={receiver.exitcode}")
                offset = observer.committed([tp], timeout=15)[0].offset
                if offset < 0:
                    offset = base
                done = offset - base
                stop = stopped_at is None and done >= 75
                finished = model.exitcode == 0 and receiver.exitcode == 0
                if stop:
                    model.kill()
                    model.join()
                    before = time.monotonic()
                    stopped_at = observer.committed([tp], timeout=15)[0].offset
                    offset = stopped_at
                    done = offset - base
                    print(now(), "kill", offset, flush=True)
                if elapsed - last >= 10 or stop or finished:
                    last = elapsed
                    rows = db.load_table(table).scan().to_arrow().num_rows
                    state = "stopped" if stop else "finished" if finished else "running"
                    log.writerow([now(), state, end, offset, end-offset, rows, count-rows,
                                  round(60*done/max(elapsed-pause, 0.001), 2)])
                    print(state, done, "lag", end-offset, "Iceberg", rows, flush=True)
                if stop:
                    group_log(group, out / "groups.log")
                    time.sleep(max(0, 120 - (time.monotonic() - before)))
                    if observer.committed([tp], timeout=15)[0].offset != stopped_at:
                        raise RuntimeError("Offset изменился во время остановки")
                    rows = db.load_table(table).scan().to_arrow().num_rows
                    log.writerow([now(), "restart", end, offset, end-offset, rows, count-rows, ""])
                    model = worker("restart.log")
                    pause = time.monotonic() - before
                    print(now(), "restart", offset, flush=True)
                    model.start()
                if finished:
                    break
                time.sleep(0.35)
        duration = time.monotonic() - started
        group_log(group, out / "groups.log")
        first_read = (out / "restart.log").read_text(encoding="utf-8").splitlines()[0].split()
        first = int(first_read[2])
        if first != stopped_at or offset != end or not 70 <= first-base <= 80:
            raise RuntimeError(f"Ошибка восстановления: {first=} {stopped_at=} {offset=} {end=}")
        if int(first_read[3]) != batch[first-base]["vacancy_id"]:
            raise RuntimeError("После рестарта прочитан неверный ID")
        integrity = verify(db.load_table(table), ids, out / "answers.csv")
        stats = dict(table=table, group=group, model=MODEL, delay_sec=DELAY, sent=count,
                     initial_offsets=starts, stopped_offset=stopped_at, resumed_offset=first,
                     resumed_vacancy_id=int(first_read[3]), **integrity,
                     pause_sec=round(pause, 2), total_sec=round(duration, 2), final_lag=end-offset,
                     active_per_min=round(60*count/(duration-pause), 2),
                     including_pause_per_min=round(60*count/duration, 2))
        (out / "summary.json").write_text(json.dumps(stats, indent=2), encoding="utf-8")
        print(stats)
    finally:
        for process in (model, receiver):
            if process.pid:
                if process.is_alive():
                    process.kill()
                process.join()


def main():
    run = datetime.now().strftime("%Y%m%d_%H%M%S")
    observer = Consumer({**CONFIG, "group.id": "decision-" + run, "enable.auto.commit": False})
    db = catalog()
    try:
        starts = topics(observer)
        print("Чтение Silver и восстановление описаний", flush=True)
        out = RESULT / run
        out.mkdir(parents=True)
        batch = prepare(db, out)
        stream(db, observer, run, out, starts, batch)
        print(out)
    finally:
        observer.close()
        db.engine.dispose()


if __name__ == "__main__":
    main()
