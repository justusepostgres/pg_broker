"""Integration tests for the pg_broker Transactional Outbox Pattern (0.2.0)."""

import os
import time
import uuid

import psycopg
import pytest
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from psycopg import sql
from psycopg.types.json import Jsonb

from conftest import DSN, Gateway


def _replace_dbname(dsn: str, dbname: str) -> str:
    parts = [p for p in dsn.split() if not p.startswith('dbname=')]
    parts.append(f'dbname={dbname}')
    return ' '.join(parts)


@pytest.fixture
def outbox_env():
    """Isolated database on pg_broker 0.2.0 with a dedicated gateway."""
    dbname = f'outbox_{uuid.uuid4().hex[:10]}'
    target_dsn = _replace_dbname(DSN, dbname)
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
    gw = None
    try:
        with psycopg.connect(target_dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION pg_broker VERSION '0.2.0'")
        gw = Gateway(dsn=target_dsn, port=19094)
        gw.start()
        yield target_dsn, f'127.0.0.1:{gw.port}'
    finally:
        if gw is not None:
            gw.stop()
            gw.log.close()
        with psycopg.connect(DSN, autocommit=True) as admin:
            admin.execute(
                'SELECT pg_terminate_backend(pid) FROM pg_stat_activity '
                'WHERE datname = %s AND pid <> pg_backend_pid()',
                (dbname,),
            )
            admin.execute(sql.SQL('DROP DATABASE IF EXISTS {}').format(sql.Identifier(dbname)))


def _consume_n(bootstrap: str, topic: str, expected: int, timeout_s: float = 10.0):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=f'grp-{uuid.uuid4().hex[:8]}',
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        consumer_timeout_ms=500,
    )
    records = []
    deadline = time.monotonic() + timeout_s
    try:
        while len(records) < expected and time.monotonic() < deadline:
            for rec in consumer:
                records.append(rec)
                if len(records) >= expected:
                    break
    finally:
        consumer.close()
    return records


def test_outbox_table_relay_atomic_and_delete_on_publish(outbox_env):
    dsn, bootstrap = outbox_env
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        admin.create_topics([NewTopic('orders-events', 4, 1)])
    finally:
        admin.close()

    with psycopg.connect(dsn) as conn:
        conn.execute('CREATE TABLE public.orders (id integer PRIMARY KEY, status text NOT NULL)')
        conn.commit()

        # 1. Rolled-back transaction: neither orders nor outbox should commit.
        with conn.transaction() as tx:
            conn.execute("INSERT INTO public.orders VALUES (1, 'aborted')")
            conn.execute(
                'INSERT INTO broker.outbox (topic, key, value, headers) VALUES (%s, %s, %s, %s)',
                ('orders-events', b'order-1', b'{"status":"aborted"}', Jsonb({'source': 'test'})),
            )
            tx.force_rollback = True

        assert conn.execute('SELECT count(*) FROM public.orders').fetchone()[0] == 0
        assert conn.execute('SELECT count(*) FROM broker.outbox').fetchone()[0] == 0

        # 2. Committed transaction: domain rows + outbox rows commit atomically.
        with conn.transaction():
            conn.execute("INSERT INTO public.orders VALUES (10, 'created'), (11, 'paid')")
            conn.execute(
                'INSERT INTO broker.outbox (topic, key, value, headers) VALUES (%s, %s, %s, %s)',
                (
                    'orders-events',
                    b'order-10',
                    b'{"id":10,"status":"created"}',
                    Jsonb({'source': 'checkout', 'empty': None}),
                ),
            )
            conn.execute(
                'SELECT public.broker_outbox_enqueue(%s, %s, %s, %s, %s)',
                (
                    'orders-events',
                    b'{"id":11,"status":"paid"}',
                    b'order-10',  # same key -> must land on the exact same partition in order
                    Jsonb([['tag', 'a'], ['tag', 'b']]),
                    None,
                ),
            )
            conn.execute(
                'INSERT INTO broker.outbox (topic, partition, value) VALUES (%s, %s, %s)',
                ('orders-events', 3, b'explicit-partition'),
            )

    records = _consume_n(bootstrap, 'orders-events', expected=3, timeout_s=10.0)
    assert len(records) == 3

    by_value = {r.value: r for r in records}
    r10 = by_value[b'{"id":10,"status":"created"}']
    r11 = by_value[b'{"id":11,"status":"paid"}']
    r_exp = by_value[b'explicit-partition']

    assert r10.key == b'order-10'
    assert dict(r10.headers) == {'source': b'checkout', 'empty': None}
    assert r11.key == b'order-10'
    assert r11.headers == [('tag', b'a'), ('tag', b'b')]
    # Same key must route to the exact same partition and preserve insertion order.
    assert r10.partition == r11.partition
    assert r10.offset < r11.offset
    assert r_exp.partition == 3

    # Outbox rows must be deleted atomically upon publish.
    with psycopg.connect(dsn) as conn:
        assert conn.execute('SELECT count(*) FROM broker.outbox').fetchone()[0] == 0


def test_direct_broker_publish_transactional(outbox_env):
    dsn, bootstrap = outbox_env
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        admin.create_topics([NewTopic('payments', 3, 1)])
    finally:
        admin.close()

    with psycopg.connect(dsn) as conn:
        conn.execute('CREATE TABLE public.payments (id integer PRIMARY KEY)')
        conn.commit()

        # Unknown topic returns Kafka error 3.
        err = conn.execute(
            "SELECT public.broker_publish('missing-topic', 'hi'::bytea)"
        ).fetchone()[0]
        assert err['error'] == 3

        # Rolled-back direct publish must not appear in Kafka.
        with conn.transaction() as tx:
            conn.execute('INSERT INTO public.payments VALUES (1)')
            res = conn.execute(
                "SELECT public.broker_publish('payments', %s, %s, %s, %s)",
                (b'aborted-payment', b'pay-1', Jsonb({'env': 'test'}), 1),
            ).fetchone()[0]
            assert res == {'error': 0, 'partition': 1, 'offset': 0}
            tx.force_rollback = True

        # Committed direct publish reuses offset 0 and is immediately visible to Kafka consumers.
        with conn.transaction():
            conn.execute('INSERT INTO public.payments VALUES (2)')
            res = conn.execute(
                "SELECT public.broker_publish('payments', %s, %s, %s, %s)",
                (b'confirmed-payment', b'pay-2', Jsonb({'source': 'direct'}), 1),
            ).fetchone()[0]
            assert res == {'error': 0, 'partition': 1, 'offset': 0}

    records = _consume_n(bootstrap, 'payments', expected=1, timeout_s=5.0)
    assert len(records) == 1
    assert records[0].partition == 1
    assert records[0].offset == 0
    assert records[0].key == b'pay-2'
    assert records[0].value == b'confirmed-payment'
    assert records[0].headers == [('source', b'direct')]


def test_outbox_waits_for_late_topic_creation(outbox_env):
    dsn, bootstrap = outbox_env
    with psycopg.connect(dsn) as conn:
        with conn.transaction():
            conn.execute(
                'INSERT INTO broker.outbox (topic, key, value) VALUES (%s, %s, %s)',
                ('late-topic', b'k1', b'waiting-event'),
            )
        # Give gateway relay a moment; row must remain safely in broker.outbox.
        time.sleep(0.3)
        assert conn.execute('SELECT count(*) FROM broker.outbox').fetchone()[0] == 1

    # Now create the topic; gateway relay should pick up and deliver the row automatically.
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        admin.create_topics([NewTopic('late-topic', 2, 1)])
    finally:
        admin.close()

    records = _consume_n(bootstrap, 'late-topic', expected=1, timeout_s=10.0)
    assert len(records) == 1
    assert records[0].key == b'k1'
    assert records[0].value == b'waiting-event'
    with psycopg.connect(dsn) as conn:
        assert conn.execute('SELECT count(*) FROM broker.outbox').fetchone()[0] == 0


def test_upgrade_from_0_1_7_to_0_2_0():
    dbname = f'outbox_upg_{uuid.uuid4().hex[:10]}'
    target_dsn = _replace_dbname(DSN, dbname)
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
    try:
        with psycopg.connect(target_dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION pg_broker VERSION '0.1.7'")
            conn.execute("ALTER EXTENSION pg_broker UPDATE TO '0.2.0'")
            ver = conn.execute(
                "SELECT extversion FROM pg_extension WHERE extname = 'pg_broker'"
            ).fetchone()[0]
            assert ver == '0.2.0'
            assert conn.execute("SELECT to_regclass('broker.outbox') IS NOT NULL").fetchone()[0]
    finally:
        with psycopg.connect(DSN, autocommit=True) as admin:
            admin.execute(sql.SQL('DROP DATABASE IF EXISTS {}').format(sql.Identifier(dbname)))
