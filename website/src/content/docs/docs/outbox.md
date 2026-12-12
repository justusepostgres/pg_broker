---
title: Transactional Outbox Pattern
description: Atomically write domain tables and Kafka events in the same PostgreSQL transaction using broker.outbox or broker_publish.
---

Because `pg_broker` stores the Kafka event log directly inside PostgreSQL, you get the **Transactional Outbox Pattern** with zero external CDC infrastructure (no Debezium, no Kafka Connect, and no dual-write gap between your database and broker).

`pg_broker` provides two complementary modes:

## 1. Outbox Table + Automatic Gateway Relay (`broker.outbox`)

Insert into your domain tables and `broker.outbox` in the same PostgreSQL transaction:

```sql
BEGIN;
INSERT INTO public.orders (id, customer_id, total) VALUES (42, 7, 199.00);

INSERT INTO broker.outbox (topic, key, value, headers)
VALUES (
    'orders-events',
    'order-42'::bytea,
    '{"event":"created","order_id":42}'::bytea,
    '{"source":"checkout"}'::jsonb
);
COMMIT;
```

For least-privilege application roles without direct table grants, call `public.broker_outbox_enqueue(...)`:

```sql
SELECT public.broker_outbox_enqueue(
    topic     => 'orders-events',
    value     => '{"event":"created","order_id":42}'::bytea,
    key       => 'order-42'::bytea,
    headers   => '{"source":"checkout"}'::jsonb,
    partition => NULL  -- NULL uses Kafka-compatible murmur2(key) % partitions
);
```

### How the Relay Works

1. An `AFTER INSERT` statement trigger on `broker.outbox` calls `pg_notify('pg_broker_outbox', '')`—delivered only if the caller's transaction commits.
2. `pg-broker-gateway` wakes immediately (with a configurable `OUTBOX_POLL_MS` fallback, default `100 ms`) and calls `public.broker_outbox_relay(max_rows)`.
3. Inside **one atomic PostgreSQL transaction** serialized by a non-blocking transaction advisory lock (`pg_try_advisory_xact_lock`):
   - Claims pending rows in strict `id` order.
   - Groups rows by `(topic, partition)` using explicit `partition` or Apache Kafka's `murmur2` key partitioner.
   - Encodes valid uncompressed Kafka magic-2 record batches (with CRC32C) in-process inside PostgreSQL—payload bytes never cross the network during relay.
   - Appends batches to `broker.batches` (firing `pg_notify('pg_broker_records', ...)` to wake Kafka consumers) and **atomically deletes** the relayed rows from `broker.outbox`.
4. Rows targeting a topic that has not been created yet remain safely in `broker.outbox` until the topic exists.

## 2. Direct Inline Transactional Publish (`public.broker_publish`)

When you want immediate zero-lag visibility on `COMMIT` without passing through `broker.outbox`:

```sql
BEGIN;
INSERT INTO public.payments (id, amount) VALUES (99, 49.00);

SELECT public.broker_publish(
    topic     => 'payments',
    value     => '{"payment_id":99,"amount":49.00}'::bytea,
    key       => 'pay-99'::bytea,
    headers   => '{"source":"billing"}'::jsonb,
    partition => NULL
);
COMMIT;
```

- Returns `{"error": 0, "partition": <p>, "offset": <off>}` on success, or Kafka error code `3` if the topic/partition does not exist.
- If the transaction rolls back, `broker.batches`, `broker.partitions.next_offset`, and the wakeup notification all roll back atomically.

## Headers Format

Both `broker.outbox.headers` and `public.broker_publish(..., headers)` accept:

- A JSON object: `'{"source":"checkout","empty":null}'::jsonb`
- A JSON array of `[key, value]` pairs (for repeated header keys): `'[["tag","a"],["tag","b"]]'::jsonb`

## Upgrading & Grants

Available in extension version `0.2.0` (`ALTER EXTENSION pg_broker UPDATE TO '0.2.0';`):

```sql
-- Gateway role
GRANT EXECUTE ON FUNCTION public.broker_outbox_relay(integer) TO broker_app;

-- Application role
GRANT EXECUTE ON FUNCTION public.broker_outbox_enqueue(text, bytea, bytea, jsonb, integer) TO app_role;
GRANT EXECUTE ON FUNCTION public.broker_publish(text, bytea, bytea, jsonb, integer) TO app_role;
```
