import argparse
import json
from pathlib import Path

from lake import SILVER, open_catalog


def prepare(root, count):
    silver = open_catalog(root).load_table(SILVER)
    fields = ("vacancy_id", "published_at", "name", "description")
    rows = silver.scan(selected_fields=fields).to_arrow().to_pylist()
    for row in rows:
        row["vacancy_id"] = int(row["vacancy_id"])
    rows.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)

    seen = set()
    batch = []
    for position, row in enumerate(rows, start=1):
        description = row["description"]
        if description in seen:
            continue
        seen.add(description)
        batch.append({**row, "published_at": row["published_at"].isoformat()})
        if len(batch) == count:
            break
    if len(batch) < count or len({row["vacancy_id"] for row in batch}) != count:
        raise ValueError("Недостаточно вакансий или в выборке повторяется vacancy_id")
    if any(row["description"] is None for row in batch):
        raise ValueError("В выборке есть NULL в description, а схема Kafka требует строку")
    return batch, {
        "source_table": SILVER,
        "source_snapshot_id": silver.current_snapshot().snapshot_id,
        "silver_rows": len(rows),
        "examined_rows": position,
        "duplicate_descriptions_skipped": position - count,
        "selected_rows": len(batch),
        "first_date": batch[0]["published_at"],
        "last_date": batch[-1]["published_at"],
        "longest_chars": max(len(row["description"]) for row in batch),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--batch", type=Path, default=Path(".runs/vacancies.jsonl"))
    parser.add_argument("--summary", type=Path, default=Path("results/selection.json"))
    parser.add_argument("--count", type=int, default=150)
    args = parser.parse_args()
    if args.count < 150:
        parser.error("--count должен быть не меньше 150")
    batch, summary = prepare(args.lake, args.count)
    args.batch.parent.mkdir(parents=True, exist_ok=True)
    with args.batch.open("w", encoding="utf-8") as file:
        for row in batch:
            file.write(json.dumps(row, ensure_ascii=False) + "\n")
    args.summary.parent.mkdir(parents=True, exist_ok=True)
    args.summary.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(summary)


if __name__ == "__main__":
    main()
