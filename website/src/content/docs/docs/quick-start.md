---
title: Quick Start
description: Build pg_broker locally, start the Kafka TCP gateway, and produce/consume events.
---

## 1. Build, Install & Start Locally

Requires Rust (`1.92.0`, pinned in `rust-toolchain.toml`), PostgreSQL 17 with server headers, a C compiler/`libclang`, and Python 3.11 (`cargo-pgrx` is not required):

```sh
# Point to your PostgreSQL 17 pg_config (example: macOS Homebrew)
export PG_CONFIG=/opt/homebrew/opt/postgresql@17/bin/pg_config

scripts/dev.sh build
scripts/install-extension.sh   # installs only pg_broker files into PostgreSQL directories
scripts/dev.sh init            # disposable cluster in .dev/pgdata on 127.0.0.1:55432

python3.11 -m venv .venv
.venv/bin/pip install -r tests/requirements.lock

scripts/dev.sh gateway         # foreground Kafka TCP gateway on 127.0.0.1:9092
```

## 2. Produce & Consume with a Standard Kafka Client

In another terminal, run the bundled `examples/client.py` (or connect any `kafka-python 2.0.2` / `confluent-kafka 2.6.1` client without version overrides):

```sh
.venv/bin/python examples/client.py
```

```python
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9092")
admin.create_topics([NewTopic("events", num_partitions=2, replication_factor=1)])
admin.close()

producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092", acks="all")
producer.send(
    "events",
    partition=0,
    key=b"order-42",
    value=b"created",
    headers=[("source", b"example")],
).get(timeout=10)
producer.close()

consumer = KafkaConsumer(
    "events",
    bootstrap_servers="127.0.0.1:9092",
    group_id="example-reader",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
)
for record in consumer:
    print(record.topic, record.partition, record.offset, record.key, record.value, record.headers)
    consumer.commit()
    break
consumer.close()
```

Restart the gateway and run again—the same consumer group resumes from its committed offset. Stop the local cluster with `scripts/dev.sh stop`.

## 3. Configure Topic Retention

Default retention is 7 days measured from broker append time. Update per-topic retention directly in PostgreSQL (in milliseconds):

```sql
UPDATE broker.topics SET retention_ms = 3600000 WHERE name = 'events';
```
