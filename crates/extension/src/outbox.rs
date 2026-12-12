use broker_protocol::{encode_batch, partition_for_key, OutboxRecord, MAX_BATCH};
use pgrx::prelude::*;
use pgrx::JsonB;
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

type HeaderPair = (String, Option<Vec<u8>>);

struct PendingRow {
    id: i64,
    timestamp_ms: i64,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    headers: Vec<HeaderPair>,
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn json_value_to_header_bytes(value: &serde_json::Value) -> Option<Vec<u8>> {
    match value {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.as_bytes().to_vec()),
        other => Some(other.to_string().into_bytes()),
    }
}

fn parse_headers(headers: Option<JsonB>) -> Result<Vec<HeaderPair>, &'static str> {
    let Some(JsonB(value)) = headers else {
        return Ok(Vec::new());
    };
    match value {
        serde_json::Value::Null => Ok(Vec::new()),
        serde_json::Value::Object(map) => {
            if map.len() > 1024 {
                return Err("too many headers");
            }
            Ok(map
                .into_iter()
                .map(|(k, v)| (k, json_value_to_header_bytes(&v)))
                .collect())
        }
        serde_json::Value::Array(items) => {
            if items.len() > 1024 {
                return Err("too many headers");
            }
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let Some(pair) = item.as_array() else {
                    return Err("header array entry must be [key, value]");
                };
                if pair.len() != 2 {
                    return Err("header array entry must have 2 elements");
                }
                let Some(k) = pair[0].as_str() else {
                    return Err("header key must be a string");
                };
                out.push((k.to_owned(), json_value_to_header_bytes(&pair[1])));
            }
            Ok(out)
        }
        _ => Err("headers must be a JSON object or array of [key, value] pairs"),
    }
}

fn estimate_record_bytes(row: &PendingRow) -> usize {
    let key_len = row.key.as_ref().map_or(0, Vec::len);
    let val_len = row.value.as_ref().map_or(0, Vec::len);
    let hdr_len: usize = row
        .headers
        .iter()
        .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len) + 16)
        .sum();
    32 + key_len + val_len + hdr_len
}

fn append_encoded_batch(
    topic: &str,
    partition: i32,
    encoded: &[u8],
    timestamps: &[i64],
) -> JsonB {
    let count = timestamps.len() as i32;
    let maximum = *timestamps.iter().max().expect("validated nonempty batch");
    let ts_json = JsonB(serde_json::json!(timestamps));
    let arguments = [
        topic.into(),
        partition.into(),
        encoded.into(),
        count.into(),
        maximum.into(),
        ts_json.into(),
    ];
    Spi::get_one_with_args::<JsonB>(
        "SELECT broker.append_bytes($1,$2,$3,$4,$5,$6)",
        &arguments,
    )
    .expect("append failed")
    .expect("append returned NULL")
}

/// Directly publish a single record into a pg_broker topic inside the caller's
/// PostgreSQL transaction. Rolls back atomically if the caller's transaction aborts.
#[pg_extern]
fn broker_publish(
    topic: Option<&str>,
    value: Option<Vec<u8>>,
    key: Option<Vec<u8>>,
    headers: Option<JsonB>,
    partition: Option<i32>,
) -> JsonB {
    let Some(topic) = topic else {
        return JsonB(serde_json::json!({"error": 3}));
    };
    let partitions = Spi::get_one_with_args::<i32>(
        "SELECT (SELECT partitions FROM broker.topics WHERE name = $1)",
        &[topic.into()],
    )
    .expect("topic lookup failed");
    let Some(partitions) = partitions else {
        return JsonB(serde_json::json!({"error": 3}));
    };
    let resolved_partition = match partition {
        Some(p) if (0..partitions).contains(&p) => p,
        Some(_) => return JsonB(serde_json::json!({"error": 3})),
        None => partition_for_key(key.as_deref(), partitions, 0),
    };
    let Ok(parsed_headers) = parse_headers(headers) else {
        return JsonB(serde_json::json!({"error": 2}));
    };
    let ts = now_millis();
    let rec = OutboxRecord {
        timestamp_ms: ts,
        key: key.as_deref(),
        value: value.as_deref(),
        headers: &parsed_headers,
    };
    let Ok(encoded) = encode_batch(&[rec]) else {
        return JsonB(serde_json::json!({"error": 2}));
    };
    let mut result = append_encoded_batch(topic, resolved_partition, &encoded, &[ts]);
    if let Some(obj) = result.0.as_object_mut() {
        obj.insert("partition".to_owned(), serde_json::json!(resolved_partition));
    }
    result
}

/// Atomically drain up to `max_rows` pending rows from `broker.outbox`, group and
/// encode them into Kafka magic-2 record batches per (topic, partition), append them
/// to `broker.batches`, and delete the relayed outbox rows in the same transaction.
#[pg_extern]
fn broker_outbox_relay(max_rows: i32) -> JsonB {
    let limit = max_rows.clamp(1, 4096);
    let locked = Spi::get_one::<bool>("SELECT pg_try_advisory_xact_lock(70472103)")
        .expect("advisory lock failed")
        .unwrap_or(false);
    if !locked {
        return JsonB(serde_json::json!({
            "error": 0,
            "relayed": 0,
            "batches": 0,
            "has_more": false,
            "busy": true
        }));
    }

    // Load topic partition counts into a sorted map.
    let mut topics: BTreeMap<String, i32> = BTreeMap::new();
    Spi::connect(|client| {
        let tup_table = client
            .select("SELECT name, partitions FROM broker.topics", None, &[])
            .expect("topic scan failed");
        for row in tup_table {
            let name: String = row["name"].value().expect("name").expect("non-null name");
            let parts: i32 = row["partitions"]
                .value()
                .expect("partitions")
                .expect("non-null partitions");
            topics.insert(name, parts);
        }
    });
    if topics.is_empty() {
        return JsonB(serde_json::json!({
            "error": 0,
            "relayed": 0,
            "batches": 0,
            "has_more": false
        }));
    }

    // Claim up to limit + 1 outbox rows in strict insertion order.
    let mut grouped: BTreeMap<(String, i32), Vec<PendingRow>> = BTreeMap::new();
    let mut fetched_count: usize = 0;
    let mut has_more = false;
    let mut skipped: usize = 0;

    Spi::connect(|client| {
        let fetch_limit = (limit as i64) + 1;
        let tup_table = client
            .select(
                "SELECT id, topic, partition, key, value, headers, \
                 (extract(epoch FROM created_at) * 1000)::bigint AS ts_ms \
                 FROM broker.outbox ORDER BY id ASC LIMIT $1 FOR UPDATE",
                None,
                &[fetch_limit.into()],
            )
            .expect("outbox scan failed");

        for row in tup_table {
            if fetched_count >= limit as usize {
                has_more = true;
                break;
            }
            fetched_count += 1;

            let id: i64 = row["id"].value().expect("id").expect("non-null id");
            let topic: String = row["topic"]
                .value()
                .expect("topic")
                .expect("non-null topic");
            let explicit_part: Option<i32> = row["partition"].value().expect("partition");
            let key: Option<Vec<u8>> = row["key"].value().expect("key");
            let value: Option<Vec<u8>> = row["value"].value().expect("value");
            let headers: Option<JsonB> = row["headers"].value().expect("headers");
            let ts_ms: i64 = row["ts_ms"].value().expect("ts_ms").unwrap_or_else(now_millis);

            let Some(&partitions) = topics.get(&topic) else {
                skipped += 1;
                continue;
            };
            let resolved_partition = match explicit_part {
                Some(p) if (0..partitions).contains(&p) => p,
                Some(_) => {
                    skipped += 1;
                    continue;
                }
                None => partition_for_key(key.as_deref(), partitions, id),
            };
            let Ok(parsed_headers) = parse_headers(headers) else {
                skipped += 1;
                continue;
            };

            grouped
                .entry((topic, resolved_partition))
                .or_default()
                .push(PendingRow {
                    id,
                    timestamp_ms: ts_ms,
                    key,
                    value,
                    headers: parsed_headers,
                });
        }
    });

    if grouped.is_empty() {
        return JsonB(serde_json::json!({
            "error": 0,
            "relayed": 0,
            "batches": 0,
            "skipped": skipped,
            "has_more": has_more
        }));
    }

    let mut relayed_ids: Vec<i64> = Vec::new();
    let mut batches_written: usize = 0;
    // Leave generous headroom for batch header (61 bytes) and varint overhead.
    let target_chunk_bytes = MAX_BATCH - 1024;

    // BTreeMap iterates in canonical (topic, partition) order, avoiding deadlocks
    // with concurrent multi-partition Produce requests.
    for ((topic, partition), rows) in &grouped {
        let mut idx = 0;
        while idx < rows.len() {
            let mut end = idx;
            let mut est_bytes = 64usize;
            while end < rows.len() && (end - idx) < 10_000 {
                let rec_bytes = estimate_record_bytes(&rows[end]);
                if end > idx && est_bytes + rec_bytes > target_chunk_bytes {
                    break;
                }
                est_bytes += rec_bytes;
                end += 1;
            }
            let slice = &rows[idx..end];
            let records: Vec<OutboxRecord<'_>> = slice
                .iter()
                .map(|r| OutboxRecord {
                    timestamp_ms: r.timestamp_ms,
                    key: r.key.as_deref(),
                    value: r.value.as_deref(),
                    headers: &r.headers,
                })
                .collect();
            let timestamps: Vec<i64> = slice.iter().map(|r| r.timestamp_ms).collect();
            let encoded = match encode_batch(&records) {
                Ok(b) => b,
                Err(_) => {
                    // Single oversized row: skip it so the rest of the outbox progresses.
                    if slice.len() == 1 {
                        skipped += 1;
                        idx = end;
                        continue;
                    }
                    // Halve the chunk and retry.
                    let half = (slice.len() / 2).max(1);
                    let sub_slice = &rows[idx..idx + half];
                    let sub_records: Vec<OutboxRecord<'_>> = sub_slice
                        .iter()
                        .map(|r| OutboxRecord {
                            timestamp_ms: r.timestamp_ms,
                            key: r.key.as_deref(),
                            value: r.value.as_deref(),
                            headers: &r.headers,
                        })
                        .collect();
                    let sub_ts: Vec<i64> = sub_slice.iter().map(|r| r.timestamp_ms).collect();
                    let Ok(b) = encode_batch(&sub_records) else {
                        skipped += 1;
                        idx += 1;
                        continue;
                    };
                    let res = append_encoded_batch(topic, *partition, &b, &sub_ts);
                    if res.0["error"] == 0 {
                        relayed_ids.extend(sub_slice.iter().map(|r| r.id));
                        batches_written += 1;
                    }
                    idx += half;
                    continue;
                }
            };

            let res = append_encoded_batch(topic, *partition, &encoded, &timestamps);
            if res.0["error"] == 0 {
                relayed_ids.extend(slice.iter().map(|r| r.id));
                batches_written += 1;
            }
            idx = end;
        }
    }

    if !relayed_ids.is_empty() {
        Spi::run_with_args(
            "DELETE FROM broker.outbox WHERE id = ANY($1)",
            &[relayed_ids.clone().into()],
        )
        .expect("outbox delete failed");
    }

    JsonB(serde_json::json!({
        "error": 0,
        "relayed": relayed_ids.len(),
        "batches": batches_written,
        "skipped": skipped,
        "has_more": has_more
    }))
}
