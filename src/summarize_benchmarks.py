import argparse
import csv
import json
from pathlib import Path


def summarize(path):
    with path.open(encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader(file))
    if len(rows) != 20 or len({row["vacancy_id"] for row in rows}) != 20:
        raise ValueError(f"{path}: нужны результаты для двадцати разных вакансий")
    total_full = sum(float(row["full_seconds"]) for row in rows)
    total_chunks = sum(float(row["chunks_seconds"]) for row in rows)
    return {
        "vacancies": len(rows),
        "full_correct": sum(row["full"] == row["expected"] for row in rows),
        "chunks_correct": sum(row["chunks"] == row["expected"] for row in rows),
        "different": sum(row["full"] != row["chunks"] for row in rows),
        "fixed_by_chunks": sum(row["full"] != row["expected"] == row["chunks"] for row in rows),
        "broken_by_chunks": sum(row["full"] == row["expected"] != row["chunks"] for row in rows),
        "full_total_seconds": round(total_full, 3),
        "chunks_total_seconds": round(total_chunks, 3),
        "full_mean_seconds": round(total_full / len(rows), 4),
        "chunks_mean_seconds": round(total_chunks / len(rows), 4),
        "time_ratio": round(total_chunks / total_full, 3),
        "chunk_requests": sum(int(row["chunk_requests"]) for row in rows),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--output", type=Path, default=Path("results/benchmarks.json"))
    args = parser.parse_args()
    summary = {path.stem: summarize(path) for path in args.files}
    args.output.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
