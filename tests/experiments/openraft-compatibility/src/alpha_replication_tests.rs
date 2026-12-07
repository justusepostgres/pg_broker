use super::{
    alpha_log::{convert, Reader, Store},
    Next, Old,
};
use broker_cluster::journal::JournalStorage;
use deadpool_postgres::{Manager, Pool};
use futures_util::StreamExt;
use openraft_next::{
    storage::{LeaderBoundedStreamError, RaftLogReader},
    type_config::alias::LeaderIdOf,
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;
use tokio_postgres::NoTls;

fn pool() -> Pool {
    Pool::builder(Manager::new(
        std::env::var("DATABASE_URL").unwrap().parse().unwrap(),
        NoTls,
    ))
    .max_size(1)
    .build()
    .unwrap()
}
fn leader() -> LeaderIdOf<Next> {
    convert(openraft_old::LeaderId::new(1, 1)).unwrap()
}
async fn populated(count: u64) -> (Pool, String, Store) {
    let pool = pool();
    let key = format!(
        "replication-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let mut store = JournalStorage::<Old>::claim(pool.clone(), key.clone())
        .await
        .unwrap();
    store
        .save_vote(openraft_old::Vote::new_committed(1, 1))
        .await
        .unwrap();
    for start in (0..count).step_by(256) {
        let entries: Vec<_> = (start..(start + 256).min(count))
            .map(|index| openraft_old::Entry {
                log_id: openraft_old::LogId::new(openraft_old::CommittedLeaderId::new(1, 1), index),
                payload: openraft_old::EntryPayload::Normal(super::Data(
                    serde_json::json!({"index":index}),
                )),
            })
            .collect();
        store.append(&entries).await.unwrap();
    }
    assert!(store.state().await.unwrap().committed.is_none());
    (pool, key, Store(Arc::new(Mutex::new(store))))
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL SQL0.1.20"]
async fn replication_stream_crosses_complete_read_limit_without_committed_frontier() {
    let (pool, _, store) = populated(5001).await;
    let mut reader = Reader(store);
    let stream = reader.leader_bounded_stream(leader(), 0..u64::MAX).await;
    futures_util::pin_mut!(stream);
    let mut count = 0;
    while let Some(entry) = stream.next().await {
        let entry = entry.unwrap();
        assert_eq!(entry.log_id.index, count);
        assert_eq!(
            serde_json::to_value(entry).unwrap()["payload"]["Normal"]["index"],
            count
        );
        // A paused stream must leave the sole pool slot available, including
        // when most of its current page remains buffered.
        if count % 251 == 0 {
            let client = tokio::time::timeout(Duration::from_secs(1), pool.get())
                .await
                .unwrap()
                .unwrap();
            client.simple_query("SELECT 1").await.unwrap();
        }
        count += 1;
    }
    assert_eq!(count, 5001);
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL SQL0.1.20"]
async fn replication_stream_fences_buffered_entries_and_terminates_after_vote_change() {
    let (_, _, store) = populated(300).await;
    let mut reader = Reader(store.clone());
    let stream = reader.leader_bounded_stream(leader(), 0..300).await;
    futures_util::pin_mut!(stream);
    assert_eq!(stream.next().await.unwrap().unwrap().log_id.index, 0);
    store
        .0
        .lock()
        .await
        .save_vote(openraft_old::Vote::new(2, 2))
        .await
        .unwrap();
    assert!(matches!(
        stream.next().await,
        Some(Err(LeaderBoundedStreamError::LeaderChanged(_)))
    ));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL SQL0.1.20"]
async fn replication_stream_owner_fences_buffered_entries_and_lazy_creation() {
    let (pool, key, store) = populated(300).await;
    let mut reader = Reader(store);
    {
        let stream = reader.leader_bounded_stream(leader(), 0..300).await;
        futures_util::pin_mut!(stream);
        assert_eq!(stream.next().await.unwrap().unwrap().log_id.index, 0);
        let _replacement = JournalStorage::<Old>::claim(pool.clone(), key)
            .await
            .unwrap();
        assert!(matches!(
            stream.next().await,
            Some(Err(LeaderBoundedStreamError::IoError(_)))
        ));
        assert!(stream.next().await.is_none());
    }
    // Construction alone must not query the stale owner or acquire a pool slot.
    let held = pool.get().await.unwrap();
    let unused = tokio::time::timeout(
        Duration::from_millis(100),
        reader.leader_bounded_stream(leader(), 0..300),
    )
    .await
    .unwrap();
    drop(unused);
    drop(held);
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL SQL0.1.20"]
async fn replication_stream_checks_initial_vote_and_range_boundaries() {
    let (_, _, store) = populated(5).await;
    let mut reader = Reader(store.clone());
    for range in [0..0, 5..10] {
        let stream = reader.leader_bounded_stream(leader(), range).await;
        futures_util::pin_mut!(stream);
        assert!(stream.next().await.is_none());
    }
    {
        let stream = reader.leader_bounded_stream(leader(), 2..4).await;
        futures_util::pin_mut!(stream);
        assert_eq!(stream.next().await.unwrap().unwrap().log_id.index, 2);
        assert_eq!(stream.next().await.unwrap().unwrap().log_id.index, 3);
        assert!(stream.next().await.is_none());
    }
    store
        .0
        .lock()
        .await
        .save_vote(openraft_old::Vote::new(2, 2))
        .await
        .unwrap();
    let stream = reader.leader_bounded_stream(leader(), 0..5).await;
    futures_util::pin_mut!(stream);
    assert!(matches!(
        stream.next().await,
        Some(Err(LeaderBoundedStreamError::LeaderChanged(_)))
    ));
    assert!(stream.next().await.is_none());
}
