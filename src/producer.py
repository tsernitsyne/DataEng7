import argparse
from pathlib import Path

from common import BROKER, event, now, producer, read_batch, send


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=Path, default=Path(".runs/vacancies.jsonl"))
    parser.add_argument("--broker", default=BROKER)
    args = parser.parse_args()
    client = producer(args.broker)
    for row in read_batch(args.batch):
        vacancy = {field: row[field] for field in ("vacancy_id", "name", "description")}
        offset = send(client, "vacancies", {**vacancy, "sent_at": now()})
        event("sent", vacancy_id=row["vacancy_id"], offset=offset)


if __name__ == "__main__":
    main()
