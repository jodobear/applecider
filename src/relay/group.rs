//! Cold, provenance-preserving operations over fixed relay groups.

use crate::event::{Event, Filter};
use crate::relay::identity::RelayIdentity;
use crate::relay::pool::{
  PooledRelay, PooledRelayError, RelayFactory, RelayPool, RelayPoolError, WebSocketRelayFactory,
};
use crate::relay::protocol::{
  ParentSignal, PublishAck, PublishError, RelayOperationError, RequestEvent, SubscriptionEvent,
  TypedRelaySocket,
};
use crate::streams::{
  Capacity, CapacityError, OperationSpec, ResetPolicy, ShareConfig, ShareError, Shared,
  TaggedMerge, dedup_lru_by,
};
use async_stream::stream;
use futures_util::StreamExt;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Immutable limits and deadlines used by a relay group.
#[derive(Clone, Debug)]
pub struct GroupConfig {
  membership_capacity: Capacity,
  dedup_capacity: Capacity,
  request_eose_grace: Duration,
  request_timeout: Duration,
}

/// A validation failure detected before a group can be constructed or activated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupConfigError {
  /// Broadcast buffer exceeds the supported eager-allocation bound.
  TooLarge { max: usize },
  /// A bounded membership queue would have no capacity.
  ZeroMembershipCapacity,
  /// A bounded deduplication cache would have no capacity.
  ZeroDedupCapacity,
  /// A request EOSE grace interval would never make forward progress.
  ZeroEoseGrace,
  /// A whole-request deadline would never make forward progress.
  ZeroRequestTimeout,
  /// The fixed member set exceeds the configured bound.
  TooManyMembers { capacity: usize },
}

impl fmt::Display for GroupConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::TooLarge { max } => write!(f, "group membership capacity must not exceed {max}"),
      Self::ZeroMembershipCapacity => f.write_str("group membership capacity must be non-zero"),
      Self::ZeroDedupCapacity => f.write_str("group deduplication capacity must be non-zero"),
      Self::ZeroEoseGrace => f.write_str("group EOSE grace must be non-zero"),
      Self::ZeroRequestTimeout => f.write_str("group request timeout must be non-zero"),
      Self::TooManyMembers { capacity } => {
        write!(f, "group has more members than its capacity of {capacity}")
      }
    }
  }
}

impl std::error::Error for GroupConfigError {}

impl Default for GroupConfig {
  fn default() -> Self {
    Self::try_new(64, 4096, Duration::from_secs(5), Duration::from_secs(30))
      .expect("the documented group defaults are valid")
  }
}

impl GroupConfig {
  /// Validates all bounded and timed group defaults.
  pub fn try_new(
    membership_capacity: usize,
    dedup_capacity: usize,
    request_eose_grace: Duration,
    request_timeout: Duration,
  ) -> Result<Self, GroupConfigError> {
    let membership_capacity =
      Capacity::for_channel(membership_capacity).map_err(|error| match error {
        CapacityError::Zero => GroupConfigError::ZeroMembershipCapacity,
        CapacityError::TooLarge { max } => GroupConfigError::TooLarge { max },
      })?;
    let dedup_capacity =
      Capacity::new(dedup_capacity).map_err(|_| GroupConfigError::ZeroDedupCapacity)?;
    if request_eose_grace.is_zero() {
      return Err(GroupConfigError::ZeroEoseGrace);
    }
    if request_timeout.is_zero() {
      return Err(GroupConfigError::ZeroRequestTimeout);
    }
    Ok(Self {
      membership_capacity,
      dedup_capacity,
      request_eose_grace,
      request_timeout,
    })
  }

  /// Maximum identities a fixed group or one dynamic emission may contain.
  pub fn membership_capacity(&self) -> Capacity {
    self.membership_capacity
  }
  /// Per-activation exact event-ID deduplication capacity.
  pub fn dedup_capacity(&self) -> Capacity {
    self.dedup_capacity
  }
  /// Grace interval beginning after the default first EOSE result.
  pub fn request_eose_grace(&self) -> Duration {
    self.request_eose_grace
  }
  /// Whole-operation deadline for finite requests.
  pub fn request_timeout(&self) -> Duration {
    self.request_timeout
  }
}

/// One value or failure, always annotated with the relay that produced it.
#[derive(Clone, Debug)]
pub struct RelayTagged<T, E> {
  /// The immutable identity of the producing relay.
  pub relay: RelayIdentity,
  /// The relay-local success or failure without loss of its concrete category.
  pub outcome: Result<T, E>,
}

/// A failure tied to a single relay rather than the group operation as a whole.
#[derive(Debug)]
pub enum GroupRelayError<F, E> {
  /// Pool lookup/construction failed for this identity.
  Pool(Arc<RelayPoolError<F>>),
  /// A pooled relay operation failed after its identity was admitted.
  Operation(PooledRelayError<E>),
}

impl<F, E: Clone> Clone for GroupRelayError<F, E> {
  fn clone(&self) -> Self {
    match self {
      Self::Pool(error) => Self::Pool(Arc::clone(error)),
      Self::Operation(error) => Self::Operation(error.clone()),
    }
  }
}

impl<F: fmt::Display, E: fmt::Display> fmt::Display for GroupRelayError<F, E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Pool(error) => write!(f, "pooled relay lookup failed: {error}"),
      Self::Operation(error) => write!(f, "pooled relay operation failed: {error}"),
    }
  }
}

impl<F: std::error::Error + 'static, E: std::error::Error + 'static> std::error::Error
  for GroupRelayError<F, E>
{
}

/// A terminal failure owned by the group operation tree.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupOperationError<E = ()> {
  /// A normalized dynamic membership snapshot exceeds the configured limit.
  /// No new child starts from the rejected snapshot; the operation ends.
  TooManyMembers { capacity: usize, actual: usize },
  /// The whole finite operation reached its deadline.
  Timeout { duration: Duration },
  /// The dynamic membership source ended with an observable error.
  Membership(E),
  /// The bounded completion view fell behind the group request source.
  Lagged { missed: u64 },
}

impl<E: fmt::Display> fmt::Display for GroupOperationError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::TooManyMembers { capacity, actual } => write!(
        f,
        "group membership has {actual} distinct relays, exceeding capacity {capacity}"
      ),
      Self::Timeout { duration } => write!(f, "group request timed out after {duration:?}"),
      Self::Membership(error) => write!(f, "group membership failed: {error}"),
      Self::Lagged { missed } => write!(f, "group request lagged and missed {missed} values"),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for GroupOperationError<E> {}

/// A composable finite-request completion policy.
// The public predicate deliberately exposes concrete NIP-01 request values;
// an alias would obscure the contract more than the one localized lint does.
#[allow(clippy::type_complexity)]
#[derive(Clone)]
pub enum GroupRequestCondition {
  /// Complete after the first EOSE and the configured grace interval.
  FirstEose,
  /// Complete after every original member has emitted EOSE or CLOSED.
  /// Dynamic requests take originals from the first nonempty snapshot that
  /// starts their children. Dynamic removal and terminal non-lag failure also
  /// settle an original once; failures stay visible as tagged errors. Later
  /// members cannot substitute for originals. Fixed requests retain their
  /// EOSE/CLOSED condition; child exhaustion can end either source sooner.
  AllCurrentRelaysSettled,
  /// Complete when a caller-supplied relay event predicate matches. The
  /// predicate also sees [`RequestEvent::UndecodableEvent`] items.
  Predicate(Arc<dyn Fn(&RelayIdentity, &RequestEvent) -> bool + Send + Sync + 'static>),
  /// Complete when any nested condition matches.
  Any(Vec<GroupRequestCondition>),
  /// Complete when all nested conditions have matched at least once.
  All(Vec<GroupRequestCondition>),
}

type RequestPredicate = dyn Fn(&RelayIdentity, &RequestEvent) -> bool + Send + Sync + 'static;

impl GroupRequestCondition {
  fn activate(&self, members: &BTreeSet<RelayIdentity>) -> ActiveGroupRequestCondition {
    match self {
      Self::FirstEose => ActiveGroupRequestCondition::FirstEose { matched: false },
      Self::AllCurrentRelaysSettled => ActiveGroupRequestCondition::AllCurrentRelaysSettled {
        pending: members.clone(),
      },
      Self::Predicate(predicate) => ActiveGroupRequestCondition::Predicate {
        predicate: Arc::clone(predicate),
        matched: false,
      },
      Self::Any(conditions) => ActiveGroupRequestCondition::Any(
        conditions
          .iter()
          .map(|condition| condition.activate(members))
          .collect(),
      ),
      Self::All(conditions) => ActiveGroupRequestCondition::All(
        conditions
          .iter()
          .map(|condition| condition.activate(members))
          .collect(),
      ),
    }
  }
  fn uses_eose_grace(&self) -> bool {
    match self {
      Self::FirstEose => true,
      Self::Any(conditions) | Self::All(conditions) => conditions.iter().any(Self::uses_eose_grace),
      _ => false,
    }
  }
}

enum ActiveGroupRequestCondition {
  FirstEose {
    matched: bool,
  },
  AllCurrentRelaysSettled {
    // Only unsettled originals. Later snapshots never add identities back.
    pending: BTreeSet<RelayIdentity>,
  },
  Predicate {
    predicate: Arc<RequestPredicate>,
    matched: bool,
  },
  Any(Vec<ActiveGroupRequestCondition>),
  All(Vec<ActiveGroupRequestCondition>),
}

impl ActiveGroupRequestCondition {
  fn members_changed(&mut self, current: &BTreeSet<RelayIdentity>) -> bool {
    match self {
      Self::AllCurrentRelaysSettled { pending } => {
        pending.retain(|relay| current.contains(relay));
        pending.is_empty()
      }
      Self::FirstEose { matched } | Self::Predicate { matched, .. } => *matched,
      Self::Any(conditions) => conditions
        .iter_mut()
        .any(|condition| condition.members_changed(current)),
      Self::All(conditions) => {
        let mut matched = true;
        for condition in conditions {
          matched &= condition.members_changed(current);
        }
        matched
      }
    }
  }

  fn settle(&mut self, relay: &RelayIdentity) -> bool {
    match self {
      Self::AllCurrentRelaysSettled { pending } => {
        pending.remove(relay);
        pending.is_empty()
      }
      Self::FirstEose { matched } | Self::Predicate { matched, .. } => *matched,
      Self::Any(conditions) => conditions
        .iter_mut()
        .any(|condition| condition.settle(relay)),
      Self::All(conditions) => {
        let mut matched = true;
        for condition in conditions {
          matched &= condition.settle(relay);
        }
        matched
      }
    }
  }

  fn observe(&mut self, relay: &RelayIdentity, event: &RequestEvent) -> bool {
    match self {
      Self::FirstEose { matched } => {
        *matched |= matches!(event, RequestEvent::Eose);
        *matched
      }
      Self::AllCurrentRelaysSettled { pending } => {
        if matches!(event, RequestEvent::Eose | RequestEvent::Closed { .. }) {
          pending.remove(relay);
        }
        pending.is_empty()
      }
      Self::Predicate { predicate, matched } => {
        *matched |= predicate(relay, event);
        *matched
      }
      Self::Any(conditions) => conditions
        .iter_mut()
        .any(|condition| condition.observe(relay, event)),
      Self::All(conditions) => {
        let mut all_matched = true;
        for condition in conditions {
          all_matched &= condition.observe(relay, event);
        }
        all_matched
      }
    }
  }
}

fn request_completion<F, E, G>(
  view: crate::streams::SharedView<RelayTagged<RequestEvent, GroupRelayError<F, E>>, G>,
  condition: GroupRequestCondition,
  members: BTreeSet<RelayIdentity>,
  eose_grace: Duration,
) -> crate::streams::BoxStream<Result<(), ShareError<G>>>
where
  F: Send + Sync + 'static,
  E: Clone + Send + 'static,
  G: Clone + Send + 'static,
{
  Box::pin(stream! {
    let mut view = Box::pin(view);
    let mut active = condition.activate(&members);
    while let Some(item) = view.next().await {
      let item = item?;
      if let Ok(event) = &item.outcome {
        if active.observe(&item.relay, event) {
          if condition.uses_eose_grace() {
            tokio::time::sleep(eose_grace).await;
          }
          yield Ok(());
          return;
        }
        tokio::task::yield_now().await;
      }
    }
  })
}

/// Membership transitions and child values share one ordered source. Controls
/// remain private so removals can settle a request without fabricated replies.
enum DynamicGroupItem<T, E> {
  Members(BTreeSet<RelayIdentity>),
  Relay(RelayTagged<T, E>),
}

type DynamicRequestStream<F, P, M> = crate::streams::BoxStream<
  Result<
    DynamicGroupItem<RequestEvent, GroupRelayError<F, RelayOperationError<P>>>,
    GroupOperationError<ShareError<M>>,
  >,
>;

type DynamicRequestValues<F, P, M> = crate::streams::BoxStream<
  Result<
    RelayTagged<RequestEvent, GroupRelayError<F, RelayOperationError<P>>>,
    GroupOperationError<ShareError<M>>,
  >,
>;

fn dynamic_request_completion<F, P, M>(
  mut source: DynamicRequestStream<F, P, M>,
  condition: GroupRequestCondition,
  eose_grace: Duration,
) -> DynamicRequestValues<F, P, M>
where
  F: Send + Sync + 'static,
  P: ParentSignal + Clone + Send + 'static,
  M: Clone + Send + 'static,
{
  Box::pin(stream! {
    let mut active: Option<ActiveGroupRequestCondition> = None;
    let mut grace: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    loop {
      let item = tokio::select! {
        biased;
        _ = async { if let Some(timer) = &mut grace { timer.as_mut().await } else { std::future::pending().await } } => return,
        item = source.next() => match item { Some(item) => item, None => return },
      };
      let item = match item { Ok(item) => item, Err(error) => { yield Err(error); return; } };
      let mut complete = false;
      let public = match item {
        DynamicGroupItem::Members(members) => {
          if let Some(condition) = &mut active {
            if grace.is_none() { complete = condition.members_changed(&members); }
          } else if !members.is_empty() {
            active = Some(condition.activate(&members));
          }
          None
        }
        DynamicGroupItem::Relay(item) => {
          if grace.is_none() && let Some(condition) = &mut active {
              complete = match &item.outcome {
                Ok(event) => condition.observe(&item.relay, event),
                Err(error) if !request_error_is_lag(error) => condition.settle(&item.relay),
                Err(_) => false,
              };
          }
          Some(item)
        }
      };
      // Start the existing coarse grace before yielding the triggering item.
      if complete && condition.uses_eose_grace() {
        grace = Some(Box::pin(tokio::time::sleep(eose_grace)));
        complete = false;
      }
      if let Some(item) = public { yield Ok(item); }
      if complete { return; }
    }
  })
}

fn request_error_is_lag<F, P: ParentSignal>(
  error: &GroupRelayError<F, RelayOperationError<P>>,
) -> bool {
  match error {
    GroupRelayError::Operation(
      PooledRelayError::Lagged { .. } | PooledRelayError::Relay(RelayOperationError::Lagged { .. }),
    ) => true,
    GroupRelayError::Operation(PooledRelayError::Relay(RelayOperationError::Transport(parent))) => {
      matches!(
        parent.stream_error(),
        Some(crate::streams::StreamError::Lagged { .. })
      )
    }
    _ => false,
  }
}

fn map_completion_error<T, E, L>(
  source: OperationSpec<T, ShareError<E>, L>,
) -> OperationSpec<T, E, ()>
where
  T: Send + 'static,
  E: From<GroupCompletionLag> + Send + 'static,
  L: Send + 'static,
{
  OperationSpec::new(move || {
    let values = source.clone().activate().map(|item| match item {
      Ok(value) => Ok(value),
      Err(ShareError::Source(error)) => Err(error),
      Err(ShareError::Lagged { missed }) => Err(E::from(GroupCompletionLag { missed })),
    });
    Ok(((), Box::pin(values) as crate::streams::BoxStream<_>))
  })
}

struct GroupCompletionLag {
  missed: u64,
}

impl<E> From<GroupCompletionLag> for GroupOperationError<E> {
  fn from(value: GroupCompletionLag) -> Self {
    Self::Lagged {
      missed: value.missed,
    }
  }
}

/// Returns the default condition: first EOSE followed by the configured grace.
pub fn complete_after_first_eose() -> GroupRequestCondition {
  GroupRequestCondition::FirstEose
}
/// Returns a condition that waits for every activation-time member to settle.
pub fn all_current_relays_settled() -> GroupRequestCondition {
  GroupRequestCondition::AllCurrentRelaysSettled
}
/// Returns a condition that completes when any supplied condition matches.
pub fn any_condition(
  conditions: impl IntoIterator<Item = GroupRequestCondition>,
) -> GroupRequestCondition {
  GroupRequestCondition::Any(conditions.into_iter().collect())
}
/// Returns a condition that completes when all supplied conditions match.
pub fn all_conditions(
  conditions: impl IntoIterator<Item = GroupRequestCondition>,
) -> GroupRequestCondition {
  GroupRequestCondition::All(conditions.into_iter().collect())
}

/// Activation-local overrides for a finite group request.
#[derive(Clone)]
pub struct GroupRequestOptions {
  condition: GroupRequestCondition,
  eose_grace: Duration,
  timeout: Duration,
  dedup_capacity: Capacity,
}

impl GroupRequestOptions {
  /// Creates operation options from immutable group defaults.
  pub fn from_config(config: &GroupConfig) -> Self {
    Self {
      condition: complete_after_first_eose(),
      eose_grace: config.request_eose_grace,
      timeout: config.request_timeout,
      dedup_capacity: config.dedup_capacity,
    }
  }
  /// Replaces the normal completion policy for one activation.
  pub fn with_condition(mut self, condition: GroupRequestCondition) -> Self {
    self.condition = condition;
    self
  }
  /// Replaces the first-EOSE grace interval for one activation.
  pub fn with_eose_grace(mut self, eose_grace: Duration) -> Result<Self, GroupConfigError> {
    if eose_grace.is_zero() {
      return Err(GroupConfigError::ZeroEoseGrace);
    }
    self.eose_grace = eose_grace;
    Ok(self)
  }
  /// Replaces the whole-request deadline for one activation.
  pub fn with_timeout(mut self, timeout: Duration) -> Result<Self, GroupConfigError> {
    if timeout.is_zero() {
      return Err(GroupConfigError::ZeroRequestTimeout);
    }
    self.timeout = timeout;
    Ok(self)
  }
  /// Replaces the event-ID deduplication bound for one activation.
  pub fn with_dedup_capacity(mut self, dedup_capacity: usize) -> Result<Self, GroupConfigError> {
    self.dedup_capacity =
      Capacity::new(dedup_capacity).map_err(|_| GroupConfigError::ZeroDedupCapacity)?;
    Ok(self)
  }
}

/// A fixed, normalized set of relays backed by one homogeneous pool.
pub struct RelayGroup<F: RelayFactory = WebSocketRelayFactory> {
  pool: RelayPool<F>,
  members: BTreeSet<RelayIdentity>,
  config: GroupConfig,
}

impl<F: RelayFactory> Clone for RelayGroup<F> {
  fn clone(&self) -> Self {
    Self {
      pool: self.pool.clone(),
      members: self.members.clone(),
      config: self.config.clone(),
    }
  }
}

impl<F: RelayFactory> RelayGroup<F> {
  /// Builds a fixed group without looking up a relay or starting a driver.
  pub fn try_new(
    pool: RelayPool<F>,
    members: impl IntoIterator<Item = RelayIdentity>,
    config: GroupConfig,
  ) -> Result<Self, GroupConfigError> {
    let members = members.into_iter().collect::<BTreeSet<_>>();
    if members.len() > config.membership_capacity.get() {
      return Err(GroupConfigError::TooManyMembers {
        capacity: config.membership_capacity.get(),
      });
    }
    Ok(Self {
      pool,
      members,
      config,
    })
  }
  /// Builds a fixed group using documented defaults.
  pub fn new(
    pool: RelayPool<F>,
    members: impl IntoIterator<Item = RelayIdentity>,
  ) -> Result<Self, GroupConfigError> {
    Self::try_new(pool, members, GroupConfig::default())
  }
  /// Returns normalized and deduplicated identities without creating demand.
  pub fn members(&self) -> impl Iterator<Item = &RelayIdentity> {
    self.members.iter()
  }
  /// Returns immutable group defaults.
  pub fn config(&self) -> &GroupConfig {
    &self.config
  }
}

// Concrete pooled relay/protocol errors are intentionally retained in the
// public operation signatures so consumers never lose per-relay provenance.
#[allow(clippy::type_complexity)]
impl<F> RelayGroup<F>
where
  F: RelayFactory + Send + Sync + 'static,
  F::Error: Send + 'static,
  F::Socket: Send + 'static,
  <F::Socket as TypedRelaySocket>::ParentEvent: Send + 'static,
{
  /// Builds an inert, merged live-subscription operation.
  ///
  /// Each member's items pass through tagged with its relay, including
  /// [`SubscriptionEvent::UndecodableEvent`]. Only events are deduplicated.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<
    RelayTagged<
      SubscriptionEvent,
      GroupRelayError<F::Error, RelayOperationError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError,
    (),
  > {
    let pool = self.pool.clone();
    let members = self.members.clone();
    let dedup_capacity = self.config.dedup_capacity;
    OperationSpec::new(move || {
      let mut merged = TaggedMerge::new();
      for relay in members.clone() {
        let child = match pool.relay_identity(relay.clone()) {
          Ok(pooled) => Box::pin(pooled.subscribe(filters.clone()).activate().map({
            let relay = relay.clone();
            move |outcome| RelayTagged {
              relay: relay.clone(),
              outcome: outcome.map_err(GroupRelayError::Operation),
            }
          })) as crate::streams::BoxStream<_>,
          Err(error) => Box::pin(futures_util::stream::iter([RelayTagged {
            relay: relay.clone(),
            outcome: Err(GroupRelayError::Pool(Arc::new(error))),
          }])),
        };
        merged.insert(relay, child);
      }
      let values = dedup_lru_by(merged, dedup_capacity, |item| match &item.value.outcome {
        Ok(SubscriptionEvent::Event(event)) => Some(event.id.clone()),
        _ => None,
      });
      Ok((
        (),
        Box::pin(
          stream! { let mut values = Box::pin(values); while let Some(item) = values.next().await { yield Ok(item.value); } },
        ),
      ))
    })
  }

  /// Builds an inert finite request using the group's documented defaults.
  pub fn request(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<
    RelayTagged<
      RequestEvent,
      GroupRelayError<F::Error, RelayOperationError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError,
    (),
  > {
    self.request_with_options(filters, GroupRequestOptions::from_config(&self.config))
  }

  /// Builds an inert finite request with activation-local completion overrides.
  pub fn request_with_options(
    &self,
    filters: Vec<Filter>,
    options: GroupRequestOptions,
  ) -> OperationSpec<
    RelayTagged<
      RequestEvent,
      GroupRelayError<F::Error, RelayOperationError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError,
    (),
  > {
    let pool = self.pool.clone();
    let members = self.members.clone();
    let completion_members = members.clone();
    let source_options = options.clone();
    let source = OperationSpec::new(move || {
      let mut merged = TaggedMerge::new();
      for relay in members.clone() {
        let child = match pool.relay_identity(relay.clone()) {
          Ok(pooled) => Box::pin(pooled.request(filters.clone()).activate().map({
            let relay = relay.clone();
            move |outcome| RelayTagged {
              relay: relay.clone(),
              outcome: outcome.map_err(GroupRelayError::Operation),
            }
          })) as crate::streams::BoxStream<_>,
          Err(error) => Box::pin(futures_util::stream::iter([RelayTagged {
            relay: relay.clone(),
            outcome: Err(GroupRelayError::Pool(Arc::new(error))),
          }])),
        };
        merged.insert(relay, child);
      }
      let values = dedup_lru_by(merged, source_options.dedup_capacity, |item| {
        match &item.value.outcome {
          Ok(RequestEvent::Event(event)) => Some(event.id.clone()),
          _ => None,
        }
      })
      .map(|item| Ok(item.value));
      Ok(((), Box::pin(values) as crate::streams::BoxStream<_>))
    });
    let condition = options.condition.clone();
    let grace = options.eose_grace;
    let completed = source.complete_when(move |view| {
      request_completion(view, condition.clone(), completion_members.clone(), grace)
    });
    map_completion_error(completed).timeout(
      options.timeout,
      GroupOperationError::Timeout {
        duration: options.timeout,
      },
    )
  }

  /// Builds an inert merged publication operation without an aggregate summary.
  pub fn publish(
    &self,
    event: Event,
  ) -> OperationSpec<
    RelayTagged<
      PublishAck,
      GroupRelayError<F::Error, PublishError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError,
    (),
  > {
    let pool = self.pool.clone();
    let members = self.members.clone();
    OperationSpec::new(move || {
      let mut merged = TaggedMerge::new();
      for relay in members.clone() {
        let child = match pool.relay_identity(relay.clone()) {
          Ok(pooled) => Box::pin(pooled.publish(event.clone()).activate().map({
            let relay = relay.clone();
            move |outcome| RelayTagged {
              relay: relay.clone(),
              outcome: outcome.map_err(GroupRelayError::Operation),
            }
          })) as crate::streams::BoxStream<_>,
          Err(error) => Box::pin(futures_util::stream::iter([RelayTagged {
            relay: relay.clone(),
            outcome: Err(GroupRelayError::Pool(Arc::new(error))),
          }])),
        };
        merged.insert(relay, child);
      }
      Ok((
        (),
        Box::pin(
          stream! { let mut merged = Box::pin(merged); while let Some(item) = merged.next().await { yield Ok(item.value); } },
        ),
      ))
    })
  }
}

/// The standard fixed group backed by the WebSocket pool factory.
pub type WebSocketRelayGroup = RelayGroup<WebSocketRelayFactory>;

/// A cold group whose normalized relay membership can change over time.
///
/// The membership factory is shared only while operations are polled. Each
/// operation keeps its own keyed child tree, so a relay can be shared by the
/// pool without sharing request, subscription, or publish demand.
pub struct DynamicRelayGroup<F: RelayFactory, M> {
  pool: RelayPool<F>,
  membership: Shared<Vec<RelayIdentity>, M>,
  config: GroupConfig,
}

impl<F: RelayFactory, M> Clone for DynamicRelayGroup<F, M> {
  fn clone(&self) -> Self {
    Self {
      pool: self.pool.clone(),
      membership: self.membership.clone(),
      config: self.config.clone(),
    }
  }
}

// Dynamic operations retain both their member-local protocol error and their
// membership-share error at the public boundary.
#[allow(clippy::type_complexity)]
impl<F, M> DynamicRelayGroup<F, M>
where
  F: RelayFactory + Send + Sync + 'static,
  F::Error: Send + 'static,
  F::Socket: Send + 'static,
  <F::Socket as TypedRelaySocket>::ParentEvent: Send + 'static,
  M: Clone + Send + 'static,
{
  /// Builds an inert replay-latest membership dependency.
  pub fn new<L>(
    pool: RelayPool<F>,
    membership: OperationSpec<Vec<RelayIdentity>, M, L>,
    config: GroupConfig,
  ) -> Self
  where
    L: Send + 'static,
  {
    let source = membership.clone();
    let shared = Shared::new(
      move || Box::pin(source.activate()),
      ShareConfig::new(config.membership_capacity.get())
        .with_replay_latest()
        .with_error_reset(ResetPolicy::Immediate)
        .with_complete_reset(ResetPolicy::Never)
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .expect("validated group membership capacity is non-zero");
    Self {
      pool,
      membership: shared,
      config,
    }
  }

  /// Builds an inert dynamic live-subscription operation.
  ///
  /// Each member's items pass through tagged with its relay, including
  /// [`SubscriptionEvent::UndecodableEvent`]. Only events are deduplicated.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<
    RelayTagged<
      SubscriptionEvent,
      GroupRelayError<F::Error, RelayOperationError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError<ShareError<M>>,
    (),
  > {
    let source = self.dynamic_operation(move |relay| relay.subscribe(filters.clone()));
    let dedup_capacity = self.config.dedup_capacity;
    OperationSpec::new(move || {
      let values = dedup_lru_by(
        source.clone().activate(),
        dedup_capacity,
        |item| match item {
          Ok(RelayTagged {
            outcome: Ok(SubscriptionEvent::Event(event)),
            ..
          }) => Some(event.id.clone()),
          _ => None,
        },
      );
      Ok(((), Box::pin(values)))
    })
  }

  /// Builds an inert dynamic finite-request operation. The membership tree is
  /// still diffed until its source completes, errors, the request is dropped,
  /// or the configured whole-operation timeout wins.
  pub fn request(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<
    RelayTagged<
      RequestEvent,
      GroupRelayError<F::Error, RelayOperationError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError<ShareError<M>>,
    (),
  > {
    self.request_with_options(filters, GroupRequestOptions::from_config(&self.config))
  }

  /// Builds an inert dynamic finite request with activation-local completion overrides.
  pub fn request_with_options(
    &self,
    filters: Vec<Filter>,
    options: GroupRequestOptions,
  ) -> OperationSpec<
    RelayTagged<
      RequestEvent,
      GroupRelayError<F::Error, RelayOperationError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError<ShareError<M>>,
    (),
  > {
    let source = self.dynamic_updates(move |relay| relay.request(filters.clone()));
    let dedup_capacity = options.dedup_capacity;
    let condition = options.condition.clone();
    let grace = options.eose_grace;
    let completed = OperationSpec::new(move || {
      let values = dedup_lru_by(
        source.clone().activate(),
        dedup_capacity,
        |item| match item {
          Ok(DynamicGroupItem::Relay(RelayTagged {
            outcome: Ok(RequestEvent::Event(event)),
            ..
          })) => Some(event.id.clone()),
          _ => None,
        },
      );
      Ok((
        (),
        dynamic_request_completion(Box::pin(values), condition.clone(), grace),
      ))
    });
    completed.timeout(
      options.timeout,
      GroupOperationError::Timeout {
        duration: options.timeout,
      },
    )
  }

  /// Builds an inert dynamic publication operation that forwards each tagged
  /// acknowledgement or failure without constructing a group summary.
  pub fn publish(
    &self,
    event: Event,
  ) -> OperationSpec<
    RelayTagged<
      PublishAck,
      GroupRelayError<F::Error, PublishError<<F::Socket as TypedRelaySocket>::ParentEvent>>,
    >,
    GroupOperationError<ShareError<M>>,
    (),
  > {
    self.dynamic_operation(move |relay| relay.publish(event.clone()))
  }

  fn dynamic_operation<T, E, Build>(
    &self,
    build: Build,
  ) -> OperationSpec<
    RelayTagged<T, GroupRelayError<F::Error, E>>,
    GroupOperationError<ShareError<M>>,
    (),
  >
  where
    T: Send + 'static,
    E: Send + 'static,
    Build: Fn(&PooledRelay<F::Socket>) -> OperationSpec<T, PooledRelayError<E>, ()>
      + Send
      + Sync
      + 'static,
  {
    let source = self.dynamic_updates(build);
    OperationSpec::new(move || {
      let values = source.clone().activate().filter_map(|item| async move {
        match item {
          Ok(DynamicGroupItem::Members(_)) => None,
          Ok(DynamicGroupItem::Relay(item)) => Some(Ok(item)),
          Err(error) => Some(Err(error)),
        }
      });
      Ok(((), Box::pin(values)))
    })
  }

  fn dynamic_updates<T, E, Build>(
    &self,
    build: Build,
  ) -> OperationSpec<
    DynamicGroupItem<T, GroupRelayError<F::Error, E>>,
    GroupOperationError<ShareError<M>>,
    (),
  >
  where
    T: Send + 'static,
    E: Send + 'static,
    Build: Fn(&PooledRelay<F::Socket>) -> OperationSpec<T, PooledRelayError<E>, ()>
      + Send
      + Sync
      + 'static,
  {
    let pool = self.pool.clone();
    let membership = self.membership.clone();
    let capacity = self.config.membership_capacity;
    let build = Arc::new(build);
    OperationSpec::new(move || {
      let pool = pool.clone();
      let membership = membership.clone();
      let build = Arc::clone(&build);
      let values = stream! {
        let mut membership = Box::pin(membership.events());
        let mut merged = TaggedMerge::new();
        let mut current = BTreeSet::new();
        let mut membership_open = true;
        loop {
          if !membership_open {
            while let Some(item) = merged.next().await { yield Ok(DynamicGroupItem::Relay(item.value)); }
            return;
          }
          let update = if merged.is_empty() { membership.next().await } else {
            tokio::select! {
              biased;
              member = membership.next() => member,
              item = merged.next() => {
                if let Some(item) = item { yield Ok(DynamicGroupItem::Relay(item.value)); }
                continue;
              }
            }
          };
          match update {
            Some(Ok(next)) => {
              let next = next.into_iter().collect::<BTreeSet<_>>();
              if next.len() > capacity.get() {
                yield Err(GroupOperationError::TooManyMembers { capacity: capacity.get(), actual: next.len() });
                return;
              }
              for relay in current.difference(&next) { merged.remove(relay); }
              for relay in next.difference(&current).cloned() {
                let child = match pool.relay_identity(relay.clone()) {
                  Ok(pooled) => Box::pin(build(&pooled).activate().map({ let relay = relay.clone(); move |outcome| RelayTagged { relay: relay.clone(), outcome: outcome.map_err(GroupRelayError::Operation) } })) as crate::streams::BoxStream<_>,
                  Err(error) => Box::pin(futures_util::stream::iter([RelayTagged { relay: relay.clone(), outcome: Err(GroupRelayError::Pool(Arc::new(error))) }])),
                };
                merged.insert(relay, child);
              }
              current = next;
              yield Ok(DynamicGroupItem::Members(current.clone()));
            }
            Some(Err(error)) => { yield Err(GroupOperationError::Membership(error)); return; }
            None => membership_open = false,
          }
        }
      };
      Ok(((), Box::pin(values)))
    })
  }
}

#[cfg(test)]
mod tests {
  use super::{DynamicRelayGroup, GroupConfig, GroupRequestCondition, RelayGroup, all_conditions};
  use crate::relay::identity::RelayIdentity;
  use crate::relay::pool::{PoolConfig, RelayFactory, RelayPool};
  use crate::relay::protocol::{
    ParentSignal, Relay, RelayCapabilities, RelayEvent, ReqAdmissionError, ReqMode,
    TypedRelaySocket,
  };
  use crate::streams::{BoxStream, Driver, SendError};
  use futures_util::{StreamExt, future::BoxFuture};
  use std::convert::Infallible;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;
  #[derive(Clone)]
  struct Parent;
  impl ParentSignal for Parent {}
  #[derive(Clone)]
  struct Socket;
  impl TypedRelaySocket for Socket {
    type ParentEvent = Parent;
    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      Box::pin(futures_util::stream::empty())
    }
    fn send_req(
      &self,
      _: String,
      _: Vec<crate::Filter>,
      _: ReqMode,
      mut cleanup: crate::streams::SendCleanup,
    ) -> BoxFuture<'static, Result<crate::streams::SendCleanup, ReqAdmissionError>> {
      Box::pin(async move {
        cleanup.arm();
        Ok(cleanup)
      })
    }
    fn close_req(&self, _: String) -> Result<(), SendError> {
      Ok(())
    }
    fn send_event(
      &self,
      _: crate::Event,
    ) -> BoxFuture<'static, Result<(), crate::relay::RelaySendError<Self::ParentEvent>>> {
      Box::pin(async { Ok(()) })
    }
    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }
    fn shutdown(&self) {}
  }
  #[derive(Clone)]
  struct Factory(Arc<AtomicUsize>);
  impl RelayFactory for Factory {
    type Socket = Socket;
    type Error = Infallible;
    fn create(
      &self,
      _: &RelayIdentity,
      _: &PoolConfig,
    ) -> Result<(Relay<Socket>, Driver), Infallible> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok((Relay::new(Socket), Box::pin(async { Ok(()) })))
    }
  }
  #[tokio::test]
  async fn fixed_group_fans_out_once_per_identity() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) =
      RelayPool::new(Factory(Arc::clone(&calls)), PoolConfig::default()).unwrap();
    let relay = RelayIdentity::try_new("wss://relay.example").unwrap();
    let group = RelayGroup::new(
      pool,
      [
        relay.clone(),
        relay,
        RelayIdentity::try_new("wss://other.example").unwrap(),
      ],
    )
    .unwrap();
    assert_eq!(group.members().count(), 2);
    let _ = group
      .subscribe(vec![crate::Filter::default()])
      .activate()
      .collect::<Vec<_>>()
      .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
  }

  #[test]
  fn settlement_recognizes_lag_at_each_request_error_layer() {
    use super::{GroupRelayError, PooledRelayError, RelayOperationError, request_error_is_lag};
    #[derive(Clone)]
    struct Lag;
    impl ParentSignal for Lag {
      fn stream_error(&self) -> Option<crate::streams::StreamError> {
        Some(crate::streams::StreamError::Lagged { missed: 1 })
      }
    }
    let errors: [GroupRelayError<Infallible, RelayOperationError<Lag>>; 3] = [
      GroupRelayError::Operation(PooledRelayError::Lagged { missed: 1 }),
      GroupRelayError::Operation(PooledRelayError::Relay(RelayOperationError::Lagged {
        missed: 1,
      })),
      GroupRelayError::Operation(PooledRelayError::Relay(RelayOperationError::Transport(Lag))),
    ];
    for error in errors {
      assert!(request_error_is_lag(&error));
    }
    let removed: GroupRelayError<Infallible, RelayOperationError<Lag>> =
      GroupRelayError::Operation(PooledRelayError::Removed);
    assert!(!request_error_is_lag(&removed));
  }

  #[test]
  fn all_condition_latches_predicates_across_distinct_events() {
    let first = RelayIdentity::try_new("wss://first.example").unwrap();
    let second = RelayIdentity::try_new("wss://second.example").unwrap();
    let condition = all_conditions([
      GroupRequestCondition::Predicate(Arc::new({
        let first = first.clone();
        move |relay, event| relay == &first && matches!(event, super::RequestEvent::Eose)
      })),
      GroupRequestCondition::Predicate(Arc::new({
        let second = second.clone();
        move |relay, event| relay == &second && matches!(event, super::RequestEvent::Eose)
      })),
    ]);
    let mut state = condition.activate(&[first.clone(), second.clone()].into_iter().collect());

    assert!(!state.observe(&first, &super::RequestEvent::Eose));
    assert!(state.observe(&second, &super::RequestEvent::Eose));

    let mut fresh = condition.activate(&[first.clone(), second.clone()].into_iter().collect());
    assert!(!fresh.observe(&second, &super::RequestEvent::Eose));
  }
  #[test]
  fn default_dedup_capacity_is_4096() {
    assert_eq!(GroupConfig::default().dedup_capacity().get(), 4096);
  }
  #[test]
  fn default_request_eose_grace_is_five_seconds() {
    assert_eq!(
      GroupConfig::default().request_eose_grace(),
      Duration::from_secs(5)
    );
  }
  #[test]
  fn default_membership_capacity_is_64() {
    assert_eq!(GroupConfig::default().membership_capacity().get(), 64);
  }

  #[tokio::test]
  async fn dynamic_group_diffs_members_without_restarts() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) =
      RelayPool::new(Factory(Arc::clone(&calls)), PoolConfig::default()).unwrap();
    let first = RelayIdentity::try_new("wss://first.example").unwrap();
    let second = RelayIdentity::try_new("wss://second.example").unwrap();
    let changes: crate::streams::OperationSpec<Vec<RelayIdentity>, (), ()> =
      crate::streams::OperationSpec::new({
        let first = first.clone();
        let second = second.clone();
        move || {
          Ok((
            (),
            Box::pin(futures_util::stream::iter([
              Ok(vec![first.clone()]),
              Ok(vec![first.clone(), second.clone()]),
              Ok(vec![second.clone()]),
            ])),
          ))
        }
      });
    let group = DynamicRelayGroup::new(pool, changes, GroupConfig::default());
    let _ = group
      .subscribe(vec![crate::Filter::default()])
      .activate()
      .collect::<Vec<_>>()
      .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn equivalent_membership_is_a_noop() {
    let first = RelayIdentity::try_new("WSS://relay.example:443/").unwrap();
    let second = RelayIdentity::try_new("wss://relay.example").unwrap();
    assert_eq!(first, second);
    let calls = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) =
      RelayPool::new(Factory(Arc::clone(&calls)), PoolConfig::default()).unwrap();
    let changes: crate::streams::OperationSpec<Vec<RelayIdentity>, (), ()> =
      crate::streams::OperationSpec::new(move || {
        Ok((
          (),
          Box::pin(futures_util::stream::iter([
            Ok(vec![first.clone()]),
            Ok(vec![second.clone(), second.clone()]),
          ])),
        ))
      });
    let group = DynamicRelayGroup::new(pool, changes, GroupConfig::default());
    let _ = group
      .subscribe(vec![crate::Filter::default()])
      .activate()
      .collect::<Vec<_>>()
      .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn initial_membership_failure_ends_subscription_without_relay_calls() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) =
      RelayPool::new(Factory(Arc::clone(&calls)), PoolConfig::default()).unwrap();
    let changes: crate::streams::OperationSpec<Vec<RelayIdentity>, (), ()> =
      crate::streams::OperationSpec::new(|| Err(()));
    let group = DynamicRelayGroup::new(pool, changes, GroupConfig::default());
    let values = group
      .subscribe(vec![crate::Filter::default()])
      .activate()
      .collect::<Vec<_>>()
      .await;
    assert_eq!(values.len(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn pending_membership_subscription_waits_without_relay_calls() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) =
      RelayPool::new(Factory(Arc::clone(&calls)), PoolConfig::default()).unwrap();
    let changes: crate::streams::OperationSpec<Vec<RelayIdentity>, (), ()> =
      crate::streams::OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::pending()))));
    let group = DynamicRelayGroup::new(pool, changes, GroupConfig::default());
    let mut operation = group.subscribe(vec![crate::Filter::default()]).activate();
    assert!(
      tokio::time::timeout(Duration::from_millis(5), operation.next())
        .await
        .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn pending_membership_request_times_out_once_without_relay_calls() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) =
      RelayPool::new(Factory(Arc::clone(&calls)), PoolConfig::default()).unwrap();
    let changes: crate::streams::OperationSpec<Vec<RelayIdentity>, (), ()> =
      crate::streams::OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::pending()))));
    let config =
      GroupConfig::try_new(64, 4096, Duration::from_secs(5), Duration::from_millis(1)).unwrap();
    let group = DynamicRelayGroup::new(pool, changes, config);
    let values = group
      .request(vec![crate::Filter::default()])
      .activate()
      .collect::<Vec<_>>()
      .await;
    assert!(matches!(
      values.as_slice(),
      [Err(super::GroupOperationError::Timeout { .. })]
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }
}
