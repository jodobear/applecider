//! Durable unresolved seconds, independent of retained event snapshots.
use crate::{
  Filter,
  relay::RelayIdentity,
  store::{
    CheckpointError,
    checkpoint::{read_image, save_new, write_image},
  },
  streams::Capacity,
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
  version: u32,
  primary: RelayIdentity,
  query: Filter,
  second: u64,
}

/// One unresolved [history boundary](super::PageProgress::Gap). No relay grant,
/// completion claim or event data. Keep a separate record for each source,
/// exact query and second, even after a successful repair request.
pub struct HistoryGap(Record);

impl HistoryGap {
  /// Capture the original filter and a missing second before advancing the
  /// host's durable cursor. Reject an unsupported or out-of-range query.
  pub fn new(primary: RelayIdentity, query: Filter, second: u64) -> Result<Self, CheckpointError> {
    if query.unsupported_tag_key().is_some()
      || query.limit == Some(0)
      || second < query.since.unwrap_or(0)
      || second > query.until.unwrap_or(u64::MAX)
    {
      return Err(CheckpointError::Invalid("invalid history gap scope"));
    }
    Ok(Self(Record {
      version: 1,
      primary,
      query,
      second,
    }))
  }

  /// Second to retry inclusively. May be zero.
  pub fn second(&self) -> u64 {
    self.0.second
  }

  /// Restrict repair to the missing second. Pass this to a fresh
  /// [refresh](super::Client::refresh) only after the host authorizes a
  /// destination. EOSE, extra rows and a higher cap cannot prove coverage.
  pub fn filter(&self, size: Capacity) -> Filter {
    let mut query = self.0.query.clone();
    query.since = Some(self.second());
    query.until = query.since;
    query.limit = Some(size.get().min(query.limit.unwrap_or(usize::MAX)));
    query
  }

  /// Save to a fresh file under the same private directory and durability
  /// requirements as [store checkpoints](crate::store::EventStore::save_checkpoint).
  /// The files commit separately. On failure retain the old cursor and gap.
  /// After a conflict or [publication error](CheckpointError::Published),
  /// load the destination and compare [the second](Self::second) as well as
  /// the scope before advancing a durable cursor. A leftover staging link
  /// does not establish that the destination was published.
  pub fn save(&self, path: &Path, max_bytes: usize) -> Result<(), CheckpointError> {
    save_new(path, |file| write_image(file, max_bytes, &self.0))
  }

  /// Load from a trusted immutable file. Check against the host's intended
  /// primary and original query, including its limit. Changing the repair
  /// page size is independent of changing this scope. No relay is contacted.
  pub fn load(
    path: &Path,
    max_bytes: usize,
    primary: &RelayIdentity,
    query: &Filter,
  ) -> Result<Self, CheckpointError> {
    let record: Record = read_image(path, max_bytes)?;
    if record.version != 1 || &record.primary != primary || &record.query != query {
      return Err(CheckpointError::Invalid(
        "history gap scope or version mismatch",
      ));
    }
    Self::new(record.primary, record.query, record.second)
  }
}
