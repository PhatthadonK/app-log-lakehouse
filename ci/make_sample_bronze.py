"""Small bronze table for CI, built with the generator + loader code (no Kafka)."""
import json, random, sys
from collections import Counter
from datetime import datetime, timedelta, timezone

sys.path[:0] = ["generator", "ingestion"]
import produce_events as gen        # build_items, build_users, simulate_session, make_dirty
import consume_to_bronze as bronze  # open_catalog, ensure_bronze_table, write_batch, to_text

def main(days=3, sessions_per_day=150, seed=7):
    rng, stats = random.Random(seed), Counter()
    items, users = gen.build_items(50, rng), gen.build_users(100, days, rng)
    now = datetime.now(timezone.utc)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    rows, offset = [], 0
    for day in range(days):
        day_start = today - timedelta(days=days - day)
        active = [u for u in users if u["signup_day"] <= day] or users
        for _ in range(sessions_per_day):
            start = day_start + timedelta(seconds=rng.randint(0, 86_399))
            for event in gen.simulate_session(rng.choice(active), start, items, rng):
                payload = gen.make_dirty(event, rng, stats)
                for _ in range(2 if rng.random() < gen.DUPLICATE_RATE else 1):
                    row = {f: bronze.to_text(payload.get(f)) for f in bronze.EVENT_FIELDS}
                    row.update(raw_payload=json.dumps(payload), parse_error=False,
                               kafka_partition=0, kafka_offset=offset,
                               kafka_timestamp=event["event_ts"],   # true time: the dbt test compares against it
                               ingest_ts=now, ingest_date=now.date())
                    rows.append(row)
                    offset += 1
    catalog = bronze.open_catalog()
    bronze.ensure_bronze_table(catalog)
    print(bronze.write_batch(catalog, rows))

if __name__ == "__main__":
    main()