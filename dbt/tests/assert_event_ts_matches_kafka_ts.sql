-- The generator sets each Kafka message timestamp to the true event time.
-- Any parsed event_ts that disagrees by >= 1 s means a timestamp format was misread
-- (e.g. 'YYYY/MM/DD' read in local time instead of UTC). Rows returned = failures.
-- 1 s tolerance: epoch-second payloads drop sub-second precision in live mode.
select event_id, event_ts, kafka_timestamp
from {{ ref('events_clean') }}
where kafka_timestamp is not null
  and abs(epoch(event_ts) - epoch(kafka_timestamp)) >= 1
