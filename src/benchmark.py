import argparse
import csv
import json
from pathlib import Path
from time import perf_counter

from model_client import DecisionModel, WORK_QUESTION


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:18080")
    parser.add_argument("--model", required=True)
    parser.add_argument("--batch", type=Path, default=Path(".runs/vacancies.jsonl"))
    parser.add_argument("--reference", type=Path, default=Path("reference/work_format.csv"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--chunk-mode", choices=("recursive", "fixed", "window"),
                        default="recursive")
    args = parser.parse_args()
    model = DecisionModel(args.url, args.model)
    vacancies = [json.loads(line) for line in args.batch.read_text(encoding="utf-8").splitlines()]
    rows = sorted(vacancies, key=lambda row: len(row["description"]), reverse=True)[:20]
    with args.reference.open(encoding="utf-8", newline="") as stream:
        expected = {int(row["vacancy_id"]): row["expected"] for row in csv.DictReader(stream)}
    if set(expected) != {row["vacancy_id"] for row in rows}:
        raise ValueError("Эталон должен покрывать ровно 20 самых длинных вакансий")
    question = {"work_format": WORK_QUESTION}
    model.ask("PHP-разработчик", "Можно работать полностью удалённо.", question)
    model.ask(rows[0]["name"], rows[0]["description"], question)
    model.format_chunks(rows[0], args.chunk_mode)

    def full(row):
        answer = model.ask(row["name"], row["description"], question)["work_format"]
        return answer, [answer]

    fields = ("vacancy_id", "characters", "expected", "full", "chunks", "full_seconds",
              "chunks_seconds", "chunk_requests", "chunk_labels")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for index, row in enumerate(rows):
            output = {"vacancy_id": row["vacancy_id"], "characters": len(row["description"]),
                      "expected": expected[row["vacancy_id"]]}
            modes = [("full", full), ("chunks", lambda row: model.format_chunks(row, args.chunk_mode))]
            if index % 2:
                modes.reverse()
            for name, classify in modes:
                start = perf_counter()
                label, parts = classify(row)
                output[name] = label
                output[f"{name}_seconds"] = round(perf_counter() - start, 6)
                if name == "chunks":
                    output["chunk_requests"] = len(parts)
                    output["chunk_labels"] = json.dumps(parts, ensure_ascii=False)
            writer.writerow(output)
            stream.flush()
            print(json.dumps(output, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
