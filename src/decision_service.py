import argparse
from time import monotonic

from common import BROKER, DECISION_GROUP, commit, consumer, event, now, producer, receive, send
from model_client import DecisionModel


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--group", default=DECISION_GROUP)
    parser.add_argument("--url", default="http://127.0.0.1:18080")
    parser.add_argument("--model", required=True)
    parser.add_argument("--chunk-threshold", type=int)
    parser.add_argument("--chunk-mode", choices=("recursive", "fixed", "window"),
                        default="recursive")
    args = parser.parse_args()
    model = DecisionModel(args.url, args.model)
    reader = consumer(args.broker, args.group)
    writer = producer(args.broker)
    reader.subscribe(["vacancies"])
    event("started", group=args.group, model=args.model)
    try:
        while True:
            msg, row = receive(reader)
            if msg is None:
                continue
            event("read", vacancy_id=row["vacancy_id"], offset=msg.offset())
            start = monotonic()
            label = model.classify(row, args.chunk_threshold, args.chunk_mode)
            result = {"vacancy_id": row["vacancy_id"], **label,
                      "model": model.name, "answered_at": now()}
            answer_offset = send(writer, "answers", result)
            commit(reader, msg)
            event("committed", vacancy_id=row["vacancy_id"], input_offset=msg.offset(),
                  next_offset=msg.offset() + 1, answer_offset=answer_offset,
                  seconds=round(monotonic() - start, 6), **label)
    finally:
        reader.close()


if __name__ == "__main__":
    main()
