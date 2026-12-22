//! Explicit restart checkpoints in a trusted host directory.

use super::{EventStore, Stored};
use crate::event::{Event, VerifiedEvent, VerifyErrorKind, is_lower_hex};
use crate::profile::{ProfileSlot, ProfileUpdate};
use crate::relay::RelayIdentity;
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

const VERSION: u32 = 1;

/// Failure to save or restore a local store checkpoint.
#[derive(Debug)]
#[non_exhaustive]
pub enum CheckpointError {
  /// A profile watch or change reader was open when save began.
  ActiveReaders,
  /// The checkpoint exceeds the caller's byte limit.
  TooLarge,
  /// The checkpoint version, content or file type is invalid.
  Invalid(&'static str),
  /// JSON decoding failed.
  Decode(serde_json::Error),
  /// A retained event failed verification.
  Event(VerifyErrorKind),
  /// File access or writing failed before publication.
  Io(io::Error),
  /// Save published the file, but staging cleanup or directory sync failed.
  /// Check the destination before retrying.
  Published(io::Error),
}

impl fmt::Display for CheckpointError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ActiveReaders => f.write_str("checkpoint requires closed store readers"),
      Self::TooLarge => f.write_str("checkpoint exceeds its byte limit"),
      Self::Invalid(reason) => write!(f, "invalid checkpoint: {reason}"),
      Self::Decode(error) => write!(f, "checkpoint JSON: {error}"),
      Self::Event(kind) => write!(f, "checkpoint event failed verification: {kind}"),
      Self::Io(error) => write!(f, "checkpoint I/O: {error}"),
      Self::Published(error) => write!(f, "checkpoint published but finalization failed: {error}"),
    }
  }
}

impl std::error::Error for CheckpointError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Io(error) | Self::Published(error) => Some(error),
      Self::Decode(error) => Some(error),
      _ => None,
    }
  }
}

impl From<io::Error> for CheckpointError {
  fn from(error: io::Error) -> Self {
    Self::Io(error)
  }
}

// Borrow fields for serialization and own decoded fields for restore. Both
// paths use the same schema. Ordered rows and cutoffs retain their FIFO age.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image<E, R, S> {
  version: u32,
  capacity: usize,
  revision: u64,
  rows: Vec<Row<E, R>>,
  current: Vec<S>,
  cutoffs: Vec<Cutoff<S>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row<E, R> {
  event: E,
  revision: u64,
  seen_on: R,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cutoff<S> {
  pubkey: S,
  created_at: u64,
  id: S,
}

impl EventStore {
  /// Writes a restart checkpoint at a fresh `path`, with at most `max_bytes`
  /// of encoded data. Drop all profile watches and change readers first.
  ///
  /// Use a durable local filesystem supporting hard links and directory
  /// sync. Keep the directory private to trusted writers and provision it
  /// before saving. The file contains event bodies and relay sightings.
  /// This operation may block. It creates a sibling file with a `.tmp` suffix
  /// and mode at most 0600, syncs it, publishes it without replacing any
  /// existing destination, then syncs the directory. An interrupted save
  /// may leave the staging name. A successful save covers this store state
  /// only. Later inserts require a new checkpoint at a new path.
  ///
  /// Returns [`CheckpointError::Published`] if the destination became visible
  /// but cleanup or durability confirmation failed.
  pub fn save_checkpoint(&self, path: &Path, max_bytes: usize) -> Result<(), CheckpointError> {
    if self.changes.subscriber_count() > 0
      || self
        .profile_watches
        .values()
        .any(|watch| watch.subscriber_count() > 0)
    {
      return Err(CheckpointError::ActiveReaders);
    }
    if self.revision == u64::MAX {
      return Err(CheckpointError::Invalid("store revision is exhausted"));
    }
    save_new(path, |file| self.write_checkpoint(file, max_bytes))
  }

  /// Restores a store from a trusted local checkpoint of at most `max_bytes`.
  ///
  /// Trust the file's writer and directory. Keep the path and file immutable
  /// during load. Retained events pass ID and signature verification again.
  /// Sightings, current IDs and cutoff ranks rely on the trusted writer.
  ///
  /// Restores event capacity, admission order, revision, profile slots and
  /// cutoff order. Rebuilds timeline and profile-history indexes. Change
  /// readers start at the restored revision with the default buffer capacity.
  /// Profile watches start fresh. Restore makes no network requests.
  ///
  /// This operation may block. Malformed, unsupported and oversized files
  /// fail without returning a partial store.
  pub fn load_checkpoint(path: &Path, max_bytes: usize) -> Result<Self, CheckpointError> {
    let image = read_image(path, max_bytes)?;
    restore(image)
  }

  fn write_checkpoint(&self, file: &File, max_bytes: usize) -> Result<(), CheckpointError> {
    let rows = self
      .order
      .values()
      .map(|id| {
        let row = &self.events[id];
        Row {
          event: row.event.as_event(),
          revision: row.revision,
          seen_on: &row.seen_on,
        }
      })
      .collect();
    let mut current: Vec<_> = self
      .profiles
      .values()
      .filter_map(ProfileSlot::current)
      .map(|event| event.as_event().id.as_str())
      .collect();
    current.sort_unstable();
    let cutoffs = self
      .evicted_profiles
      .order
      .values()
      .map(|pubkey| {
        let (_, Reverse(created_at), id) = &self.evicted_profiles.by_author[pubkey];
        Cutoff {
          pubkey: pubkey.as_str(),
          created_at: *created_at,
          id: id.as_str(),
        }
      })
      .collect();
    let image = Image {
      version: VERSION,
      capacity: self.capacity,
      revision: self.revision,
      rows,
      current,
      cutoffs,
    };
    write_image(file, max_bytes, &image)
  }
}

pub(crate) fn save_new(
  path: &Path,
  write: impl FnOnce(&File) -> Result<(), CheckpointError>,
) -> Result<(), CheckpointError> {
  let path = std::path::absolute(path)?;
  let mut name = path
    .file_name()
    .ok_or(CheckpointError::Invalid("checkpoint needs a filename"))?
    .to_os_string();
  name.push(".tmp");
  let staging = path.with_file_name(name);
  let parent = File::open(path.parent().expect("an absolute filename has a parent"))?;
  let file = OpenOptions::new()
    .write(true)
    .create_new(true)
    .mode(0o600)
    .open(&staging)?;
  let publish = write(&file)
    .and_then(|()| file.sync_all().map_err(Into::into))
    .and_then(|()| fs::hard_link(&staging, path).map_err(Into::into));
  let cleanup = fs::remove_file(staging);
  publish?;
  cleanup
    .and(parent.sync_all())
    .map_err(CheckpointError::Published)
}

pub(crate) fn read_image<T: serde::de::DeserializeOwned>(
  path: &Path,
  max_bytes: usize,
) -> Result<T, CheckpointError> {
  let path = std::path::absolute(path)?;
  let limit = u64::try_from(max_bytes).unwrap_or(u64::MAX);
  let metadata = fs::symlink_metadata(&path)?;
  if !metadata.is_file() {
    return Err(CheckpointError::Invalid(
      "checkpoint must be a regular file",
    ));
  }
  if metadata.len() > limit {
    return Err(CheckpointError::TooLarge);
  }
  let mut bytes = Vec::new();
  File::open(path)?
    .take(limit.saturating_add(1))
    .read_to_end(&mut bytes)?;
  if bytes.len() > max_bytes {
    return Err(CheckpointError::TooLarge);
  }
  serde_json::from_slice(&bytes).map_err(CheckpointError::Decode)
}

pub(crate) fn write_image(
  file: &File,
  max_bytes: usize,
  image: &impl Serialize,
) -> Result<(), CheckpointError> {
  let mut writer = ByteLimit {
    inner: BufWriter::new(file),
    remaining: max_bytes,
    exceeded: false,
  };
  if let Err(error) = serde_json::to_writer(&mut writer, image) {
    return Err(if writer.exceeded {
      CheckpointError::TooLarge
    } else {
      CheckpointError::Io(error.into())
    });
  }
  writer.flush()?;
  Ok(())
}

struct ByteLimit<W> {
  inner: W,
  remaining: usize,
  exceeded: bool,
}

impl<W: Write> Write for ByteLimit<W> {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    if bytes.len() > self.remaining {
      self.exceeded = true;
      return Err(io::Error::other("checkpoint exceeds its byte limit"));
    }
    let written = self.inner.write(bytes)?;
    self.remaining -= written;
    Ok(written)
  }

  fn flush(&mut self) -> io::Result<()> {
    self.inner.flush()
  }
}

fn restore(image: Image<Event, Vec<String>, String>) -> Result<EventStore, CheckpointError> {
  use CheckpointError::Invalid;
  if image.version != VERSION {
    return Err(Invalid("unsupported checkpoint version"));
  }
  if image.capacity == 0 || image.cutoffs.len() > image.capacity {
    return Err(Invalid("invalid event or cutoff capacity"));
  }
  if image.revision == u64::MAX || (image.revision == 0) != image.rows.is_empty() {
    return Err(Invalid("invalid store revision"));
  }
  // An eviction or protected-row refusal needs at least one retained event.
  if image.rows.is_empty() && !image.cutoffs.is_empty() {
    return Err(Invalid("empty store cannot have profile cutoffs"));
  }
  let mut store = EventStore::new();
  store.capacity = image.capacity;
  store.revision = image.revision;

  // A resize can leave retained rows above capacity. Keep them and let
  // future inserts apply ordinary retention. Do not replay admission here.
  let mut previous = 0;
  for row in image.rows {
    if row.revision <= previous || row.revision > store.revision {
      return Err(Invalid("invalid row revision"));
    }
    previous = row.revision;
    let event =
      VerifiedEvent::try_from(row.event).map_err(|error| CheckpointError::Event(error.kind()))?;
    let raw = event.as_event();
    if store.events.contains_key(&raw.id) {
      return Err(Invalid("duplicate event ID"));
    }
    let mut seen_on = BTreeSet::new();
    for url in row.seen_on {
      let relay = RelayIdentity::try_new(&url).map_err(|_| Invalid("invalid relay sighting"))?;
      if relay.as_str() != url || !seen_on.insert(relay) {
        return Err(Invalid("noncanonical or duplicate relay sighting"));
      }
    }
    store.by_time.add(&event);
    store.order.insert(row.revision, raw.id.clone());
    store.profile_ids.add(raw);
    store.events.insert(
      raw.id.clone(),
      Stored {
        event,
        seen_on,
        revision: row.revision,
      },
    );
  }
  for id in image.current {
    let event = store
      .get(&id)
      .ok_or(Invalid("current profile is missing"))?
      .clone();
    let raw = event.as_event();
    let mut slot =
      ProfileSlot::new(raw.pubkey.clone()).map_err(|_| Invalid("invalid profile author"))?;
    if !matches!(slot.offer(event.clone()), ProfileUpdate::Replaced { .. })
      || store.profiles.insert(raw.pubkey.clone(), slot).is_some()
    {
      return Err(Invalid("invalid or duplicate profile slot"));
    }
  }
  let mut cutoff_ids = HashSet::new();
  let evicted = &mut store.evicted_profiles;
  for cutoff in &image.cutoffs {
    if !is_lower_hex(&cutoff.pubkey, 64)
      || !nostr::key::PublicKey::from_hex(&cutoff.pubkey).is_ok_and(|key| key.xonly().is_ok())
      || !is_lower_hex(&cutoff.id, 64)
      || store.events.contains_key(&cutoff.id)
      || store.profiles.contains_key(&cutoff.pubkey)
      || !cutoff_ids.insert(&cutoff.id)
      || evicted.by_author.contains_key(&cutoff.pubkey)
    {
      return Err(Invalid("invalid or duplicate profile cutoff"));
    }
    // Only relative age affects expiration. Restart the counter at the
    // number of retained cutoffs, in their original recording order.
    evicted.recorded += 1;
    evicted
      .order
      .insert(evicted.recorded, cutoff.pubkey.clone());
    evicted.by_author.insert(
      cutoff.pubkey.clone(),
      (
        evicted.recorded,
        Reverse(cutoff.created_at),
        cutoff.id.clone(),
      ),
    );
  }
  Ok(store)
}
