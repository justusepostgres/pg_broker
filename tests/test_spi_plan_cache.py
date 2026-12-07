"""Run only against the explicitly compiled SPI-plan-cache extension candidate."""
import os
import psycopg
from psycopg import sql
import pytest
from conftest import DSN, batch_storage_relation
from test_broker import create, make_batch, name

pytestmark = pytest.mark.skipif(os.getenv('PG_BROKER_TEST_SPI_PLAN_CACHE') != '1',
                                reason='requires opt-in spi-plan-cache build')


def append(conn, topic, partition=0):
    return conn.execute('SELECT public.broker_append_bytes(%s,%s,%s)',
                        (topic, partition, make_batch())).fetchone()[0]


def test_cached_plan_survives_commit_rollback_and_helper_ddl(gateway):
    topic = create()
    with psycopg.connect(DSN, autocommit=True) as conn:
        assert append(conn, topic) == dict(error=0, offset=0)
        with pytest.raises(RuntimeError, match='rollback'):
            with conn.transaction():
                assert append(conn, topic) == dict(error=0, offset=1)
                raise RuntimeError('rollback')
        assert append(conn, topic) == dict(error=0, offset=1)
        with pytest.raises(RuntimeError, match='rollback DDL'):
            with conn.transaction():
                conn.execute("""CREATE OR REPLACE FUNCTION broker.append_bytes(
                    t text,p integer,bytes bytea,n integer,maximum bigint,ts jsonb)
                    RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,broker
                    AS $$BEGIN RETURN '{"error":7}'::jsonb; END$$""")
                assert append(conn, topic) == dict(error=7)
                raise RuntimeError('rollback DDL')
        assert append(conn, topic) == dict(error=0, offset=2)


def test_cached_plan_supports_trigger_reentry(gateway):
    topic = create(partitions=2)
    function, trigger = name(), name()
    with psycopg.connect(DSN, autocommit=True) as conn:
        storage = batch_storage_relation(conn)
        conn.execute(sql.SQL('''CREATE FUNCTION broker.{}() RETURNS trigger
            LANGUAGE plpgsql AS $body$ BEGIN
            IF pg_trigger_depth()=1 AND NEW.topic={} AND NEW.partition=0 THEN
              PERFORM public.broker_append_bytes(NEW.topic,1,NEW.data);
            END IF;
            RETURN NEW; END $body$''').format(sql.Identifier(function), sql.Literal(topic)))
        conn.execute(sql.SQL('CREATE TRIGGER {} AFTER INSERT ON {} FOR EACH ROW EXECUTE FUNCTION broker.{}()')
                     .format(sql.Identifier(trigger), storage, sql.Identifier(function)))
        try:
            assert append(conn, topic) == dict(error=0, offset=0)
            assert append(conn, topic) == dict(error=0, offset=1)
            assert conn.execute('SELECT partition,next_offset FROM broker.partitions WHERE topic=%s ORDER BY partition',
                                (topic,)).fetchall() == [(0, 2), (1, 2)]
        finally:
            conn.execute(sql.SQL('DROP TRIGGER {} ON {}').format(sql.Identifier(trigger), storage))
            conn.execute(sql.SQL('DROP FUNCTION broker.{}()').format(sql.Identifier(function)))


def test_cached_plan_recovers_after_sql_error_on_same_backend(gateway):
    topic = create()
    with psycopg.connect(DSN, autocommit=True) as conn:
        backend = conn.execute('SELECT pg_backend_pid()').fetchone()[0]
        storage = batch_storage_relation(conn)
        assert append(conn, topic) == dict(error=0, offset=0)
        for expected in range(1, 4):
            function, trigger = name(), name()
            # The error occurs inside SPI after INSERT, rather than in Rust's
            # pre-SPI record validation. Transaction rollback removes the hook.
            with pytest.raises(psycopg.Error, match='injected cached-plan SQL failure'):
                with conn.transaction():
                    conn.execute(sql.SQL('''CREATE FUNCTION broker.{}() RETURNS trigger
                        LANGUAGE plpgsql AS $body$ BEGIN
                        IF NEW.topic={} THEN
                          RAISE EXCEPTION 'injected cached-plan SQL failure';
                        END IF;
                        RETURN NEW; END $body$''').format(sql.Identifier(function), sql.Literal(topic)))
                    conn.execute(sql.SQL('CREATE TRIGGER {} AFTER INSERT ON {} FOR EACH ROW EXECUTE FUNCTION broker.{}()')
                                 .format(sql.Identifier(trigger), storage, sql.Identifier(function)))
                    append(conn, topic)
            assert conn.execute('SELECT pg_backend_pid()').fetchone()[0] == backend
            assert conn.execute('SELECT next_offset FROM broker.partitions WHERE topic=%s',
                                (topic,)).fetchone()[0] == expected
            assert append(conn, topic) == dict(error=0, offset=expected)
