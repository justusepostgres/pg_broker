-- Transactional Outbox Pattern:
-- 1. broker.outbox table + AFTER INSERT statement trigger waking gateways via LISTEN/NOTIFY.
-- 2. public.broker_outbox_enqueue(...) least-privilege SQL helper.
-- 3. public.broker_outbox_relay(max_rows) atomic outbox -> broker.batches relay (delete on publish).
-- 4. public.broker_publish(...) direct zero-lag transactional publish into broker.batches.

CREATE TABLE broker.outbox (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 topic text NOT NULL,
 partition integer,
 key bytea,
 value bytea,
 headers jsonb NOT NULL DEFAULT '{}'::jsonb,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CONSTRAINT outbox_headers_type CHECK (jsonb_typeof(headers) IN ('object', 'array')),
 CONSTRAINT outbox_payload_size CHECK (
  octet_length(coalesce(key, ''::bytea)) + octet_length(coalesce(value, ''::bytea)) <= 983040
 )
);
CREATE INDEX outbox_topic_id_idx ON broker.outbox (topic, id);

SELECT pg_catalog.pg_extension_config_dump('broker.outbox', '');
SELECT pg_catalog.pg_extension_config_dump(
 pg_catalog.pg_get_serial_sequence('broker.outbox', 'id')::regclass, ''
);

CREATE FUNCTION broker.notify_outbox() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, broker AS $$
BEGIN
 -- Delivered only after the caller's transaction commits.
 PERFORM pg_notify('pg_broker_outbox', '');
 RETURN NULL;
END $$;

CREATE TRIGGER outbox_notify_after_insert
 AFTER INSERT ON broker.outbox
 FOR EACH STATEMENT
 EXECUTE FUNCTION broker.notify_outbox();

CREATE FUNCTION public.broker_outbox_enqueue(
 topic text,
 value bytea DEFAULT NULL,
 key bytea DEFAULT NULL,
 headers jsonb DEFAULT '{}'::jsonb,
 partition integer DEFAULT NULL
) RETURNS bigint
LANGUAGE sql VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, broker AS $$
 INSERT INTO broker.outbox (topic, partition, key, value, headers)
 VALUES (topic, partition, key, value, coalesce(headers, '{}'::jsonb))
 RETURNING id;
$$;

CREATE FUNCTION public.broker_publish(
 topic text,
 value bytea DEFAULT NULL,
 key bytea DEFAULT NULL,
 headers jsonb DEFAULT '{}'::jsonb,
 partition integer DEFAULT NULL
) RETURNS jsonb
AS 'MODULE_PATHNAME', 'broker_publish_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, broker;

CREATE FUNCTION public.broker_outbox_relay(max_rows integer DEFAULT 500) RETURNS jsonb
AS 'MODULE_PATHNAME', 'broker_outbox_relay_wrapper'
LANGUAGE c VOLATILE STRICT PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, broker;

REVOKE ALL ON TABLE broker.outbox FROM PUBLIC;
REVOKE ALL ON FUNCTION broker.notify_outbox() FROM PUBLIC;
REVOKE ALL ON FUNCTION public.broker_outbox_enqueue(text, bytea, bytea, jsonb, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.broker_publish(text, bytea, bytea, jsonb, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.broker_outbox_relay(integer) FROM PUBLIC;
