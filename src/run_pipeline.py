import argparse
import csv
import json
import subprocess
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from time import monotonic, sleep

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common import BROKER, DECISION_GROUP, ROOT, SINK_GROUP, VALIDATORS, consumer, now, read_batch
from lake import ANSWERS, ANSWER_SCHEMA, open_catalog, read_answers


def json_events(path):
    if not path.exists():
        return []
    # A child may still be writing the final line.
    lines = path.read_bytes().split(b"\n")[:-1]
    return [json.loads(line) for line in lines if line.strip()]


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def verify(lake, table, batch, output):
    rows = read_answers(lake, table)
    expected = [row["vacancy_id"] for row in batch]
    counts = Counter(row["vacancy_id"] for row in rows)
    report = {
        "expected": len(expected), "iceberg_rows": len(rows), "distinct_ids": len(counts),
        "missing_ids": sorted(set(expected) - counts.keys()),
        "extra_ids": sorted(counts.keys() - set(expected)),
        "duplicate_counts": {key: count for key, count in counts.items() if count > 1},
    }
    write_json(output / "verification.json", report)
    if (len(rows) != len(expected) or report["missing_ids"] or report["extra_ids"]
            or report["duplicate_counts"]):
        raise ValueError(f"Iceberg verification failed: {report}")
    by_id = {row["vacancy_id"]: row for row in rows}
    for row in rows:
        VALIDATORS["answers"].validate(row)
    with (output / "answers.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=ANSWER_SCHEMA.names)
        writer.writeheader()
        writer.writerows(by_id[key] for key in expected)
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--url", default="http://127.0.0.1:18080")
    parser.add_argument("--batch", type=Path, default=Path(".runs/vacancies.jsonl"))
    parser.add_argument("--table", default=ANSWERS)
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--pause", type=int, default=120)
    parser.add_argument("--stop-after", type=int, default=75)
    parser.add_argument("--chunk-threshold", type=int)
    parser.add_argument("--chunk-mode", choices=("recursive", "fixed", "window"),
                        default="recursive")
    parser.add_argument("--logs", type=Path, default=Path("logs"))
    parser.add_argument("--results", type=Path, default=Path("results"))
    args = parser.parse_args()
    batch = read_batch(args.batch)
    if args.pause < 1 or not 1 <= args.stop_after < len(batch):
        parser.error("Нужна положительная пауза и остановка внутри батча")
    local_catalog = open_catalog(args.lake)
    namespace, _ = args.table.split(".", 1)
    local_catalog.create_namespace_if_not_exists(namespace)
    if local_catalog.table_exists(args.table) and read_answers(args.lake, args.table):
        parser.error("Для контрольного прогона нужна пустая таблица. Задайте другое --table")
    admin = AdminClient({"bootstrap.servers": args.broker})
    existing = admin.list_topics(timeout=10).topics
    reader = consumer(args.broker, "hw7-monitor")
    processes = []
    try:
        for name in ("vacancies", "answers"):
            partition = TopicPartition(name, 0)
            if name in existing:
                if list(existing[name].partitions) != [0]:
                    raise ValueError(f"В топике {name} нужна ровно одна партиция")
                if reader.get_watermark_offsets(partition, timeout=5) != (0, 0):
                    raise ValueError(f"Топик {name} уже использовался. Нужен свежий брокер")
            else:
                admin.create_topics([NewTopic(name, 1, 1)])[name].result(12)
        args.logs.mkdir(parents=True, exist_ok=True)
        args.results.mkdir(parents=True, exist_ok=True)
        if any((args.logs / f"{name}.jsonl").exists()
               for name in ("producer", "decision-before", "decision-after", "sink")):
            raise ValueError("Укажите пустую папку --logs для нового прогона")

        def start(script, log, *options):
            with (args.logs / f"{log}.jsonl").open("wb") as out, \
                    (args.logs / f"{log}.stderr.log").open("wb") as err:
                process = subprocess.Popen(
                    [sys.executable, "-B", "-X", "utf8", str(ROOT / "src" / f"{script}.py"),
                     "--broker", args.broker, *options],
                    stdout=out, stderr=err,
                )
            processes.append(process)
            return process

        def assert_running(*children):
            for name, process in children:
                if process.poll() is not None:
                    raise RuntimeError(f"{name} exited with {process.returncode}; see stderr log")

        def group_offset(group, topic):
            request = ConsumerGroupTopicPartitions(group, [TopicPartition(topic, 0)])
            result = admin.list_consumer_group_offsets([request], request_timeout=5)[group].result(6)
            return max(result.topic_partitions[0].offset, 0)

        def cli(label):
            with (args.logs / "consumer-groups.log").open("a", encoding="utf-8") as file:
                file.write(f"\n{now()} {label}\n")
                for group in (DECISION_GROUP, SINK_GROUP):
                    result = subprocess.run(
                        ["docker", "compose", "exec", "-T", "kafka", "kafka-consumer-groups",
                         "--bootstrap-server", "kafka:29092", "--describe", "--group", group],
                        cwd=ROOT, capture_output=True, text=True, timeout=30, check=True,
                    )
                    file.write(result.stdout + result.stderr)

        def wait_for_offset(phase, target, children, interval):
            deadline = monotonic() + 1800
            while True:
                assert_running(*children)
                state = sample(phase)
                if state["decision_offset"] >= target:
                    return state
                if monotonic() > deadline:
                    raise TimeoutError(f"{phase}: no completion at target {target}")
                sleep(interval)

        fields = ("timestamp", "elapsed_seconds", "phase", "vacancies_end", "decision_offset",
                  "vacancies_lag", "iceberg_rows", "end_to_end_lag", "answers_end", "sink_offset",
                  "answers_lag")
        started = monotonic()
        with (args.results / "metrics.csv").open("w", encoding="utf-8", newline="") as stream:
            metrics = csv.DictWriter(stream, fieldnames=fields)
            metrics.writeheader()

            def sample(phase):
                vacancy_end = reader.get_watermark_offsets(TopicPartition("vacancies", 0), timeout=5)[1]
                answer_end = reader.get_watermark_offsets(TopicPartition("answers", 0), timeout=5)[1]
                decision = group_offset(DECISION_GROUP, "vacancies")
                sink_offset = group_offset(SINK_GROUP, "answers")
                saved = [row["table_rows"] for row in json_events(args.logs / "sink.jsonl")
                         if row["event"] == "persisted"]
                iceberg_count = saved[-1] if saved else 0
                row = dict(zip(fields, (
                    now(), round(monotonic() - started, 3), phase, vacancy_end, decision,
                    max(vacancy_end - decision, 0), iceberg_count, max(vacancy_end - iceberg_count, 0),
                    answer_end, sink_offset, max(answer_end - sink_offset, 0),
                )))
                metrics.writerow(row)
                stream.flush()
                return row

            sink = start("consumer", "sink", "--lake", str(args.lake), "--table", args.table)
            sender = start("producer", "producer", "--batch", str(args.batch))
            if sender.wait(timeout=120):
                raise RuntimeError("Producer failed; see producer.stderr.log")
            sample("queued")
            options = ["--model", args.model, "--url", args.url]
            if args.chunk_threshold is not None:
                options += ["--chunk-threshold", str(args.chunk_threshold),
                            "--chunk-mode", args.chunk_mode]
            pre = start("decision_service", "decision-before", *options)
            wait_for_offset("running", args.stop_after, [("decision", pre), ("sink", sink)], 0.4)
            pre.kill()
            pre.wait(timeout=15)
            stopped = sample("stopped")
            print(f"Stopped PID {pre.pid} at offset {stopped['decision_offset']}", flush=True)
            if not args.stop_after <= stopped["decision_offset"] < len(batch):
                raise RuntimeError("Decision Service did not stop in the middle of the batch")
            outage_start = monotonic()
            cli("stopped")
            while (remaining := args.pause - (monotonic() - outage_start)) > 0:
                sleep(min(5, remaining))
                sample("paused")
            before_restart = sample("before_restart")
            resumed = start("decision_service", "decision-after", *options)
            downtime = monotonic() - outage_start
            print(f"Restarted as PID {resumed.pid} after {downtime:.1f} s", flush=True)
            wait_for_offset("resumed", len(batch), [("decision", resumed), ("sink", sink)], 0.5)
            drain_deadline = monotonic() + 60
            while True:
                assert_running(("sink", sink))
                final = sample("draining")
                if final["answers_lag"] == 0 and final["iceberg_rows"] == len(batch):
                    break
                if monotonic() >= drain_deadline:
                    raise TimeoutError("Sink has not consumed all answers")
                sleep(0.5)
            sample("completed")
            cli("completed")

        before = json_events(args.logs / "decision-before.jsonl")
        after = json_events(args.logs / "decision-after.jsonl")
        first = next(row for row in after if row["event"] == "read")
        if first["offset"] != stopped["decision_offset"] or first["offset"] != before_restart["decision_offset"]:
            raise ValueError(f"Restart did not resume at the committed offset: {first}")
        commits = [row for row in before + after if row["event"] == "committed"]
        useful_seconds = sum(row["seconds"] for row in commits)
        elapsed = (datetime.fromisoformat(commits[-1]["timestamp"]) -
                   datetime.fromisoformat(before[0]["timestamp"])).total_seconds()
        summary = {
            "model": args.model, "table": args.table, "chunk_threshold": args.chunk_threshold,
            "chunk_mode": args.chunk_mode if args.chunk_threshold is not None else None,
            "stopped_pid": pre.pid,
            "restarted_pid": resumed.pid, "stopped_offset": stopped["decision_offset"],
            "lag_at_stop": stopped["vacancies_lag"], "offset_before_restart": before_restart["decision_offset"],
            "first_resumed_offset": first["offset"], "first_resumed_vacancy_id": first["vacancy_id"],
            "downtime_seconds": round(downtime, 3), "final_lag": final["vacancies_lag"],
            "final_sink_lag": final["answers_lag"], "elapsed_seconds": elapsed,
            "active_processing_seconds": round(useful_seconds, 3), "vacancies_per_minute_including_pause":
                round(len(batch) * 60 / elapsed, 2), "vacancies_per_minute_excluding_pause":
                round(len(batch) * 60 / (elapsed - downtime), 2),
        }
        write_json(args.results / "restart.json", summary)
        print(verify(args.lake, args.table, batch, args.results), flush=True)
    finally:
        reader.close()
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)


if __name__ == "__main__":
    main()
