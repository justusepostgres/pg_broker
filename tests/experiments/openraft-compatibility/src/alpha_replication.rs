//! SQL20 replication stream for the isolated alpha engine, not production wiring.
use super::{
    alpha_log::{convert, error, Store},
    Next, Old,
};
use broker_cluster::reader::ReplicationPage;
use futures_util::{stream, Stream};
use openraft_next::{
    errors::LeaderChanged,
    storage::{LeaderBoundedStreamError, LeaderBoundedStreamResult},
    type_config::alias::{EntryOf, LeaderIdOf, VoteOf},
};
use std::{collections::VecDeque, ops::RangeBounds};

struct Cursor {
    store: Store,
    leader: LeaderIdOf<Next>,
    bounds: Option<(u64, u64)>,
    initialized: bool,
    end: Option<openraft_old::LogId<u64>>,
    next: u64,
    buffered: VecDeque<EntryOf<Next>>,
}

impl Cursor {
    async fn next(&mut self) -> Result<Option<EntryOf<Next>>, LeaderBoundedStreamError<Next>> {
        // Check durable ownership and vote even when a page still has buffered
        // entries. Checking only at page boundaries could emit an old leader's
        // buffered suffix after a completed vote change. Each check releases its
        // transaction before yielding; this is a read linearization, not a lease.
        let vote = self.store.0.lock().await.read_vote().await.map_err(error)?;
        let next_vote: Option<VoteOf<Next>> = convert(vote)?;
        if !next_vote
            .as_ref()
            .is_some_and(|v| v.is_committed() && v.leader_id() == &self.leader)
        {
            return Err(LeaderChanged::new(self.leader, next_vote).into());
        }
        let expected = vote.expect("committed vote checked");
        if !self.initialized {
            self.initialized = true;
            let Some((start, requested_end)) = self.bounds else {
                return Ok(None);
            };
            let mut store = self.store.0.lock().await;
            let Some(last) = store.state().await.map_err(error)?.last else {
                return Ok(None);
            };
            let end = requested_end.min(last.index);
            if start > end {
                return Ok(None);
            }
            // Capture one exact endpoint, never materialize the entire interval.
            let entries = store.read(end, end, 1).await.map_err(error)?;
            if entries.len() != 1 || entries[0].log_id.index != end {
                return Err(error("replication endpoint unavailable").into());
            }
            self.end = Some(entries[0].log_id);
            self.next = start;
        }
        let Some(end) = self.end else { return Ok(None) };
        if self.buffered.is_empty() {
            let reader = self.store.0.lock().await.reader();
            match reader
                .replication_page(self.next, end, expected)
                .await
                .map_err(error)?
            {
                ReplicationPage::<Old>::LeaderChanged(vote) => {
                    return Err(LeaderChanged::new(self.leader, convert(vote)?).into());
                }
                ReplicationPage::Entries(page) => {
                    for entry in page {
                        self.buffered.push_back(convert(entry)?);
                    }
                }
            }
        }
        let entry = self
            .buffered
            .pop_front()
            .expect("nonempty validated SQL page");
        if entry.log_id.index == end.index {
            self.end = None;
        } else {
            self.next = entry
                .log_id
                .index
                .checked_add(1)
                .ok_or_else(|| error("replication index overflow"))?;
        }
        Ok(Some(entry))
    }
}

pub(super) fn entries(
    store: Store,
    leader: LeaderIdOf<Next>,
    range: impl RangeBounds<u64>,
) -> impl Stream<Item = LeaderBoundedStreamResult<Next>> + Send {
    // No database work before polling; try_unfold drops its cursor after error.
    // At most one SQL page (256 entries / 8 MiB encoded) is retained. A paused or
    // dropped stream retains no transaction, writer mutex or pool connection.
    stream::try_unfold(
        Cursor {
            store,
            leader,
            bounds: super::paged_stream::interval(&range),
            initialized: false,
            end: None,
            next: 0,
            buffered: VecDeque::new(),
        },
        |mut cursor| async move { Ok(cursor.next().await?.map(|entry| (entry, cursor))) },
    )
}
