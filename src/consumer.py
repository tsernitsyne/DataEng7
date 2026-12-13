import argparse
from pathlib import Path
from time import monotonic

import pyarrow as pa

from common import BROKER, SINK_GROUP, commit, consumer, event, receive
from lake import ANSWERS, ANSWER_SCHEMA, open_catalog


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--table", default=ANSWERS)
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--group", default=SINK_GROUP)
    args = parser.parse_args()
    catalog = open_catalog(args.lake)
    table = catalog.create_table_if_not_exists(args.table, schema=ANSWER_SCHEMA)
    persisted = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    pending = {}
    last_message = None
    flush_after = None
    duplicates = 0
    reader = consumer(args.broker, args.group)
    reader.subscribe(["answers"])
    event("started", group=args.group, table=args.table, existing_rows=len(persisted))
    try:
        while True:
            msg, row = receive(reader, 0.25)
            if msg is not None:
                if msg.partition() != 0:
                    raise ValueError("Для этой реализации у answers должна быть одна партиция")
                if last_message is None:
                    flush_after = monotonic() + 2
                last_message = msg
                key = row["vacancy_id"]
                if key in persisted or key in pending:
                    duplicates += 1
                else:
                    pending[key] = row
            if last_message is not None and (len(pending) >= 10 or monotonic() >= flush_after):
                if pending:
                    table.append(pa.Table.from_pylist(list(pending.values()), schema=ANSWER_SCHEMA))
                    persisted.update(pending)
                commit(reader, last_message)
                event("persisted", table_rows=len(persisted), appended_rows=len(pending),
                      duplicate_messages=duplicates, next_offset=last_message.offset() + 1)
                pending.clear()
                last_message = None
                duplicates = 0
    finally:
        reader.close()


if __name__ == "__main__":
    main()
