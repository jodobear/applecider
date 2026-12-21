//! Local NIP-65 discovery. A preview never starts or authorizes a connection.
use super::{Client, ReadError};
use crate::{
  Filter,
  relay::{RelayIdentity, TypedRelaySocket},
  streams::Capacity,
};
use nostr::key::PublicKey;
use std::{collections::BTreeMap, fmt, ops::RangeInclusive};

/// Which events a host intends to find.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayPurpose {
  /// Look for events from this author on their write relays.
  AuthorPosts,
  /// Look for events mentioning this author on their read relays.
  Mentions,
}

/// Intersection of the current retained list with a host's explicit choices.
/// Recheck authority at dispatch, including after a restart.
#[derive(Debug)]
#[non_exhaustive]
pub struct RelayRoutes {
  /// Store revision observed during selection.
  pub revision: u64,
  /// Exact signed kind-10002 event used for this plan.
  pub list_id: String,
  /// Eligible destinations in host order, without duplicates.
  pub relays: Vec<RelayIdentity>,
  /// Eligible list entries excluded by host choices or the request budget.
  pub omitted: usize,
}

/// Why a local route preview could not be produced.
#[derive(Debug)]
#[non_exhaustive]
pub enum RouteError {
  Read(ReadError),
  /// Winning list is too old or too new for the caller.
  OutsideWindow {
    list_id: String,
    created_at: u64,
  },
  /// Invalid r tag or repeated canonical relay identity.
  Malformed {
    list_id: String,
    index: usize,
  },
}

impl fmt::Display for RouteError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Read(e) => e.fmt(f),
      Self::OutsideWindow { .. } => f.write_str("relay list outside the requested time window"),
      Self::Malformed { index, .. } => write!(f, "invalid or repeated relay at tag {index}"),
    }
  }
}

impl std::error::Error for RouteError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Read(e) => Some(e),
      _ => None,
    }
  }
}

/// Exact filter for a list refresh from a separately authorized source.
pub fn relay_list_filter(author: PublicKey) -> Filter {
  Filter {
    authors: Some(vec![author.to_hex()]),
    kinds: Some(vec![10002]),
    limit: Some(1),
    ..Filter::default()
  }
}

impl<S: TypedRelaySocket> Client<S>
where
  S::ParentEvent: Sync,
{
  /// Preview destinations using the newest retained list for one author.
  ///
  /// No network demand. Returns `Ok(None)` when the local cache has no list.
  /// An empty intersection stays empty. A malformed or out-of-window winner
  /// returns an error without searching older versions. Eviction can change
  /// the winner. The caller supplies the inclusive time window and a fresh
  /// ordered choice of relays. The result carries no permission to connect.
  pub async fn relay_routes(
    &self,
    author: PublicKey,
    window: RangeInclusive<u64>,
    purpose: RelayPurpose,
    allowed: &[RelayIdentity],
    limit: Capacity,
  ) -> Result<Option<RelayRoutes>, RouteError> {
    let page = self
      .timeline(&relay_list_filter(author), limit)
      .await
      .map_err(RouteError::Read)?;
    let Some(row) = page.events.first() else {
      return Ok(None);
    };
    let event = row.as_event();
    if !window.contains(&event.created_at) {
      return Err(RouteError::OutsideWindow {
        list_id: event.id.clone(),
        created_at: event.created_at,
      });
    }
    let mut candidates = BTreeMap::new();
    for (index, tag) in event.tags.iter().enumerate() {
      if tag[0] != "r" {
        continue;
      }
      let invalid = || RouteError::Malformed {
        list_id: event.id.clone(),
        index,
      };
      let eligible = match &tag[1..] {
        [_] => true,
        [_, marker] if marker == "read" => purpose == RelayPurpose::Mentions,
        [_, marker] if marker == "write" => purpose == RelayPurpose::AuthorPosts,
        _ => return Err(invalid()),
      };
      let relay = RelayIdentity::try_new(&tag[1]).map_err(|_| invalid())?;
      if candidates.insert(relay, eligible).is_some() {
        return Err(invalid());
      }
    }
    let relays = allowed
      .iter()
      .filter(|relay| candidates.remove(*relay) == Some(true))
      .take(limit.get())
      .cloned()
      .collect();
    Ok(Some(RelayRoutes {
      revision: page.revision,
      list_id: event.id.clone(),
      relays,
      omitted: candidates.values().filter(|v| **v).count(),
    }))
  }
}
