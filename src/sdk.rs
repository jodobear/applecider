//! Concurrent reads against one store.
//!
//! All readers share retained events. Use one client per data-sharing policy.
//! Choose a relay factory and use [`ReadSession`] to run both drivers on Tokio.
//! For local fixtures, [`ReadRelayFactory::loopback`](crate::relay::ReadRelayFactory::loopback)
//! restricts connections to numeric loopback addresses and disables publication.
//! For manual control use [`Client::open`] and [`RelayPool::new`](crate::relay::RelayPool::new).
//! On success or error, shut down and await both drivers.
//! No automatic routing or retries.
//!
//! - Read a bounded [page](Client::timeline) or [observe](Client::observe) the
//!   latest view. Slow observers can skip intermediate snapshots.
//! - Keep a [live lease](Client::follow) while polling [refreshes](Client::refresh)
//!   concurrently. A timeout on one relay leaves accepted rows in the store.
//!   Inspect each report for dropped events, even after EOSE.
//! - For ordered evidence, register [`Client::watch_inserts`] before starting
//!   a feed or reading its first page.
//!
//! ```
//! use applecider::{Filter, sdk::WebSocketClient, store::EventStore, streams::Capacity};
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let (client, driver) = WebSocketClient::open(EventStore::new(), Capacity::new(4)?, || 1000);
//! let task = tokio::spawn(driver);
//! let notes = Filter { kinds: Some(vec![1]), ..Default::default() };
//! let page = client.timeline(&notes, Capacity::new(50)?).await?;
//! assert!(page.events.is_empty());
//! client.shutdown();
//! let store = task.await?;
//! assert_eq!(store.revision(), page.revision);
//! # Ok(())
//! # }
//! ```
//!
//! Fetch one [history](Client::history) page.
//!
//! ```no_run
//! use applecider::{Filter, relay::WebSocketRelayFactory, sdk::ReadSession,
//!     store::EventStore, streams::Capacity};
//! use std::time::{Duration, SystemTime, UNIX_EPOCH};
//!
//! async fn read(url: &str) -> Result<(), Box<dyn std::error::Error>> {
//!     let size = Capacity::new(50)?;
//!     let (session, relay) = ReadSession::open(
//!         WebSocketRelayFactory, url, EventStore::new(), Capacity::new(2)?,
//!         || SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
//!     )?;
//!     let notes = Filter { kinds: Some(vec![1]), ..Default::default() };
//!     let mut pages = session.client().history(&relay, notes, size);
//!     let result = pages.next_page(Duration::from_secs(5)).await;
//!     let end = session.shutdown().await;
//!     let stopped = end.shutdown.inspect_err(|e| eprintln!("{e}"));
//!     if let Some(page) = result? {
//!         if page.report.is_timeout() && let Some(store) = end.store {
//!             eprintln!("timeout, retained {} events", store.len());
//!         }
//!         println!("{:?}, accepted {}, clean {}", page.progress, page.report.accepted, page.report.is_clean());
//!     }
//!     stopped.map_err(Into::into)
//! }
//! ```

mod account;
pub use account::{AccountSession, Attempt, PlanError, Publication};
#[cfg(unix)]
mod gap;
#[cfg(unix)]
pub use gap::HistoryGap;
mod history;
mod routes;
mod session;
pub use history::{BoundedHistoryPage, History, HistoryPage, PageProgress};
pub use routes::{RelayPurpose, RelayRoutes, RouteError, relay_list_filter};
pub use session::{OpenError, ReadSession, SessionEnd, ShutdownError};

use crate::Filter;
use crate::client::{BoundedRelayFetch, FetchEnd, FetchError, FetchLimits, FetchStop, RelayFetch};
use crate::event::VerifiedEvent;
use crate::profile::{ProfileContent, PubkeyError};
use crate::relay::{PooledRelay, ReqMode, RequestEvent, SubscriptionEvent, TypedRelaySocket};
use crate::store::{EventStore, InsertOutcome, ProfileView, StoreChange, Timeline};
use crate::streams::{BoxStream, Capacity, Shutdown, StreamError};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::sync::{Arc, Weak};
use std::time::Duration;
use std::{fmt, future};
use tokio::sync::{mpsc, oneshot, watch};

/// Local admission or lifecycle failure. A relay failure appears in its
/// [`RelayFetch`] report instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadError {
  /// Command queue or active relay read budget is full.
  Busy,
  /// Driver stopped before answering, or a lease has no further reports.
  Ended,
  /// A finite refresh requires a positive deadline.
  ZeroTimeout,
  /// Invalid profile key.
  InvalidKey(PubkeyError),
}

impl fmt::Display for ReadError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Busy => f.write_str("client read capacity exhausted"),
      Self::Ended => f.write_str("client or read ended"),
      Self::ZeroTimeout => f.write_str("refresh timeout must be positive"),
      Self::InvalidKey(e) => e.fmt(f),
    }
  }
}

impl std::error::Error for ReadError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidKey(error) => Some(error),
      _ => None,
    }
  }
}

/// A lease on one live request. Clone to share it. Dropping the last
/// lease frees its read slot at once and wakes the driver to cancel the
/// request, even when admission is full. No relay acknowledgement is awaited.
/// An event that passed the driver's lease check can still commit after drop.
/// Cancellation cannot roll back that synchronous admission. Later frames stop.
#[derive(Clone)]
#[must_use]
pub struct Live<E>(watch::Receiver<ReadStatus<E>>);

#[derive(Clone)]
struct ReadStatus<E> {
  fetch: BoundedRelayFetch<E>,
  oldest: Option<u64>,
  eose_revision: Option<u64>,
}

impl<E: Clone> Live<E> {
  /// Latest counts and relay outcome. EOSE leaves a live request open.
  pub fn report(&self) -> RelayFetch<E> {
    self.0.borrow().fetch.report.clone()
  }

  /// Store revision when the driver processed this request's first EOSE.
  /// Returns `None` until then. Later events, repeated EOSE, failure and
  /// shutdown leave it unchanged.
  ///
  /// Register [ordered inserts](Client::watch_inserts) before [following](Client::follow).
  /// Inserts with higher revisions came after EOSE, even if they arrived
  /// before [`Self::initial`] returned. Revisions include other reads too.
  pub fn eose_revision(&self) -> Option<u64> {
    self.0.borrow().eose_revision
  }

  /// Wait for EOSE or a terminal failure, keeping the live subscription.
  /// A relay can stay silent indefinitely. Set a deadline in the caller.
  /// Reports coalesce, so a later failure can supersede EOSE. The last
  /// report remains available after shutdown. EOSE does not prove liveness.
  pub async fn initial(&mut self) -> Result<RelayFetch<E>, ReadError> {
    self
      .0
      .wait_for(|s| s.fetch.report.end.is_some())
      .await
      .map(|s| s.fetch.report.clone())
      .map_err(|_| ReadError::Ended)
  }

  /// Waits for a newer report, coalescing intermediate values. Inspect
  /// [`Self::report`] for the terminal reason. Returns [`ReadError::Ended`]
  /// once the sender has closed and all updates have been seen.
  pub async fn changed(&mut self) -> Result<(), ReadError> {
    self.0.changed().await.map_err(|_| ReadError::Ended)
  }
}

/// Client for the built-in [`WebSocketPool`](crate::relay::WebSocketPool).
pub type WebSocketClient = Client<crate::relay::Nip01Codec<crate::transport::ManagedSocket>>;

/// A cloneable handle. Commands are admitted when their futures are polled.
#[derive(Clone)]
pub struct Client<S: TypedRelaySocket> {
  tx: mpsc::Sender<Command<FetchError<S>>>,
  revision: watch::Receiver<u64>,
  stop: Shutdown,
}

enum Command<E> {
  Import(VerifiedEvent, oneshot::Sender<InsertOutcome>),
  Profile(
    String,
    oneshot::Sender<Result<BoxStream<ProfileView>, PubkeyError>>,
  ),
  Changes(oneshot::Sender<BoxStream<Result<StoreChange, StreamError>>>),
  Timeline(Filter, Capacity, oneshot::Sender<Timeline>),
  Start(Active<E>, oneshot::Sender<Result<(), ReadError>>),
}

impl<S: TypedRelaySocket> Client<S>
where
  S::ParentEvent: Sync,
{
  /// Returns a handle and a driver that owns the store. Poll the driver
  /// alongside calls, then await it to recover the store. The driver stops
  /// on shutdown or when all clients and local timeline streams are gone.
  /// Keep a client alive while using a live lease. `max_reads` limits active
  /// relay reads. A slot frees when the read ends or its last lease drops.
  /// Further starts at capacity fail with [`ReadError::Busy`]. Up to 32
  /// commands may wait for admission.
  ///
  /// `now` returns the current Unix time in seconds. [Store admission](EventStore::insert)
  /// rejects new profiles dated more than 15 minutes ahead of this clock.
  pub fn open(
    store: EventStore,
    max_reads: Capacity,
    now: impl Fn() -> u64 + Send + 'static,
  ) -> (Self, impl Future<Output = EventStore> + Send + 'static) {
    let (tx, rx) = mpsc::channel(32);
    let (updates, revision) = watch::channel(store.revision());
    let stop = Shutdown::new();
    let driver = drive(store, max_reads, now, rx, updates, stop.clone());
    (Self { tx, revision, stop }, driver)
  }

  /// Stop accepting work and wake the owner without using a queue slot.
  pub fn shutdown(&self) {
    self.stop.shutdown();
  }

  async fn call<T>(
    &self,
    command: impl FnOnce(oneshot::Sender<T>) -> Command<FetchError<S>>,
  ) -> Result<T, ReadError> {
    if self.stop.is_shutdown() {
      return Err(ReadError::Ended);
    }
    let (tx, rx) = oneshot::channel();
    self.tx.try_send(command(tx)).map_err(|error| match error {
      mpsc::error::TrySendError::Full(_) => ReadError::Busy,
      mpsc::error::TrySendError::Closed(_) => ReadError::Ended,
    })?;
    rx.await.map_err(|_| ReadError::Ended)
  }

  /// Import a verified event into the local store without relay provenance.
  ///
  /// Uses the store's admission rules and the driver's clock. Successful
  /// changes notify local observers; duplicates and refusals keep the revision.
  /// This does not publish the event or start any relay request.
  ///
  /// Returns [`ReadError::Busy`] if the command queue is full, or
  /// [`ReadError::Ended`] if the driver stops before answering. Dropping this
  /// future before the driver begins admission skips the import. Once admission
  /// begins, cancellation cannot roll it back and the outcome may be unknown
  /// to the caller.
  pub async fn import(&self, event: VerifiedEvent) -> Result<InsertOutcome, ReadError> {
    self.call(|reply| Command::Import(event, reply)).await
  }

  /// Open a local store watch. No relay request. The watch belongs to
  /// the store, so it remains usable after the driver returns the store.
  pub async fn watch_profile(&self, pubkey: &str) -> Result<BoxStream<ProfileView>, ReadError> {
    self
      .call(|reply| Command::Profile(pubkey.to_owned(), reply))
      .await?
      .map_err(ReadError::InvalidKey)
  }

  /// Watches readable metadata for one author in the local store.
  ///
  /// Yields the current profile if readable, then readable replacements.
  /// Skips absent and unreadable content. Use [`Self::watch_profile`] to
  /// detect missing or unreadable current data. Slow readers skip intermediate
  /// states. Dropping this stream releases its store watch. No relay request.
  pub async fn watch_profile_content(
    &self,
    pubkey: &str,
  ) -> Result<BoxStream<ProfileContent>, ReadError> {
    let watch = self.watch_profile(pubkey).await?;
    Ok(Box::pin(watch.filter_map(|view| {
      future::ready(
        view
          .current
          .and_then(|event| ProfileContent::parse(&event.as_event().content).ok()),
      )
    })))
  }

  /// Watches newly retained event IDs in store revision order.
  ///
  /// Register before [`Self::follow`], including on reconnect. Waiting for
  /// EOSE first can miss a note that arrives immediately afterward.
  /// Sightings advance the store revision without yielding an insert.
  ///
  /// After [`StreamError::Lagged`], keep polling this reader for surviving
  /// inserts. Replacing it discards that queue. The missed count includes
  /// overwritten sightings. Rebuild the view with [`Self::timeline_when_ready`], keeping
  /// the history gap open. A snapshot cannot recover evicted events.
  ///
  /// Each record describes its commit. Query an exact ID for the current row.
  /// The stream follows the store. Dropping it stops this local reader.
  pub async fn watch_inserts(
    &self,
  ) -> Result<BoxStream<Result<StoreChange, StreamError>>, ReadError> {
    let changes = self.call(Command::Changes).await?;
    Ok(Box::pin(changes.filter_map(|change| {
      future::ready(match change {
        Ok(change) if !change.outcome.stored => None,
        item => Some(item),
      })
    })))
  }

  /// Read a local snapshot. See [`EventStore::timeline`] for selection rules.
  pub async fn timeline(&self, filter: &Filter, size: Capacity) -> Result<Timeline, ReadError> {
    self
      .call(|reply| Command::Timeline(filter.clone(), size, reply))
      .await
  }

  /// Read one local snapshot, waiting for queue space if the driver is busy.
  /// Use [`Self::timeline`] for immediate admission or [`Self::observe`] for updates.
  /// Dropping the future releases a pending reservation. Shutdown returns
  /// [`ReadError::Ended`]. This leaves any ordered insert stream untouched.
  pub async fn timeline_when_ready(
    &self,
    filter: &Filter,
    size: Capacity,
  ) -> Result<Timeline, ReadError> {
    let answered = async {
      let slot = self.tx.reserve().await.map_err(|_| ReadError::Ended)?;
      let (tx, rx) = oneshot::channel();
      slot.send(Command::Timeline(filter.clone(), size, tx));
      rx.await.map_err(|_| ReadError::Ended)
    };
    tokio::select! {
      biased;
      _ = self.stop.cancelled() => Err(ReadError::Ended),
      result = answered => result,
    }
  }

  /// First snapshot on first poll, then a fresh snapshot when the store
  /// revision advances. A slow reader skips intermediate states. Unrelated
  /// changes can yield the same rows at a newer revision. No network demand.
  /// A full command queue delays the snapshot. Shutdown ends the stream
  /// with [`ReadError::Ended`] during a snapshot or `None` between snapshots.
  pub fn observe(&self, filter: Filter, size: Capacity) -> BoxStream<Result<Timeline, ReadError>> {
    let client = self.clone();
    let mut revisions = self.revision.clone();
    Box::pin(async_stream::try_stream! {
      loop {
        let page = client.timeline_when_ready(&filter, size).await?;
        let position = page.revision;
        yield page;
        // Recheck the current revision even if a write raced snapshot delivery.
        tokio::select! {
          biased;
          _ = client.stop.cancelled() => break,
          result = revisions.wait_for(|r| *r > position) => {
            if result.is_err() {
              break;
            }
          }
        }
      }
    })
  }

  /// Admit one live operation. Admission does not imply connection or EOSE.
  /// Separate calls create independent operations. Clone the lease to share.
  /// See [`Live`] for the cancellation boundary of an admitted event.
  ///
  /// # Keep a live feed open during a profile refresh
  ///
  /// Run both drivers as in the [module example](crate::sdk). Allow at least two
  /// concurrent reads. Keep the [`Live`] lease after [`FetchEnd::Eose`].
  /// EOSE ends the initial batch. Later notes can still arrive.
  ///
  /// ```no_run
  /// use applecider::{Filter, relay::WebSocketPool,
  ///     sdk::WebSocketClient, streams::Capacity};
  /// use futures_util::StreamExt;
  /// use std::time::Duration;
  ///
  /// async fn read(client: &WebSocketClient, pool: &WebSocketPool, url: &str,
  ///               author: String) -> Result<(), Box<dyn std::error::Error>> {
  ///     let relay = pool.relay(url)?;
  ///     let notes = Filter {
  ///         authors: Some(vec![author.clone()]), kinds: Some(vec![1]), ..Filter::default()
  ///     };
  ///     let mut live = client.follow(&relay, notes.clone()).await?;
  ///     let budget = Duration::from_secs(5);
  ///     if !tokio::time::timeout(budget, live.initial()).await??.is_clean() {
  ///         return Err("initial feed interrupted or rejected frames".into());
  ///     }
  ///
  ///     let mut feed = client.observe(notes, Capacity::new(50)?);
  ///     let refresh = client.refresh_profile(&relay, &author, budget);
  ///     tokio::pin!(refresh);
  ///     let report = loop {
  ///         tokio::select! {
  ///             biased;
  ///             result = &mut refresh => break result?,
  ///             page = feed.next() => {
  ///                 let page = page.ok_or("feed ended")??;
  ///                 println!("{} retained notes", page.events.len());
  ///             }
  ///         }
  ///     };
  ///     if !report.is_clean() || !live.report().is_clean() {
  ///         return Err("read interrupted or rejected frames".into());
  ///     }
  ///     println!("accepted {} profile frames", report.accepted);
  ///     Ok(())
  /// }
  /// ```
  ///
  /// EOSE does not guarantee coverage. Check both reports for invalid or
  /// refused events. Refresh can finish before the first snapshot. Dropping
  /// the last lease cancels the follow. The caller still owns driver shutdown.
  /// [`Self::observe`] can skip revisions. For ordered inserts and explicit
  /// lag, register [`Self::watch_inserts`] before starting the follow.
  /// Request missing history only with the caller's authorization.
  pub async fn follow(
    &self,
    relay: &PooledRelay<S>,
    filter: Filter,
  ) -> Result<Live<FetchError<S>>, ReadError> {
    let op = relay
      .clone()
      .with_retry_attempts(0)
      .subscribe(vec![filter.clone()]);
    let replies = op.activate().map(|item| item.map(ReadReply::Unmeasured));
    self
      .start(
        BoundedRelayFetch::new(relay.identity().clone()),
        filter,
        Box::pin(replies),
        ReqMode::Subscribe,
      )
      .await
  }

  /// Request the latest metadata for one author from one relay. The relay
  /// learns the public key. A limit of one is a hint, not a work bound.
  /// Use [`Self::watch_profile`] for cached data and subsequent changes.
  /// Empty EOSE leaves the cached profile intact.
  pub async fn refresh_profile(
    &self,
    relay: &PooledRelay<S>,
    author: &str,
    timeout: Duration,
  ) -> Result<RelayFetch<FetchError<S>>, ReadError> {
    crate::profile::check_pubkey(author).map_err(ReadError::InvalidKey)?;
    let profile = Filter {
      authors: Some(vec![author.to_owned()]),
      kinds: Some(vec![0]),
      limit: Some(1),
      ..Default::default()
    };
    self.refresh(relay, profile, timeout).await
  }

  /// Refresh from one source. Poll independent refreshes together for
  /// multiple relays. Drop to cancel. Already committed events stay visible.
  /// An event that passed the driver's lease check can still commit after drop.
  /// Cancellation cannot roll back that synchronous admission. Later frames stop.
  /// Inspect counts as well as EOSE, which does not guarantee local retention.
  /// Use [`RelayFetch::is_timeout`] for a relay deadline. A zero timeout
  /// returns [`ReadError::ZeroTimeout`] before sending a request.
  /// If the driver stops after admission, returns the counts so far with
  /// `end: None`.
  pub async fn refresh(
    &self,
    relay: &PooledRelay<S>,
    filter: Filter,
    timeout: Duration,
  ) -> Result<RelayFetch<FetchError<S>>, ReadError> {
    let status = self.request_page(relay, filter, timeout, None).await?;
    Ok(status.fetch.report)
  }

  async fn request_page(
    &self,
    relay: &PooledRelay<S>,
    filter: Filter,
    timeout: Duration,
    limits: Option<FetchLimits>,
  ) -> Result<ReadStatus<FetchError<S>>, ReadError> {
    if timeout.is_zero() {
      return Err(ReadError::ZeroTimeout);
    }
    let mut fetch = BoundedRelayFetch::new(relay.identity().clone());
    let filters = vec![filter.clone()];
    let replies: BoxStream<_> = if let Some(limits) = limits {
      fetch.stop = fetch.exhausted(limits);
      if fetch.stop.is_some() {
        return Ok(ReadStatus {
          fetch,
          oldest: None,
          eose_revision: None,
        });
      }
      let op = relay.measured_request(filters, timeout);
      Box::pin(
        op.activate()
          .map(move |item| item.map(|(reply, bytes)| ReadReply::Measured(reply, bytes, limits))),
      )
    } else {
      let op = relay
        .clone()
        .with_retry_attempts(0)
        .request_with_timeout(filters, timeout);
      Box::pin(
        op.activate()
          .map(|item| item.map(|reply| ReadReply::Unmeasured(reply.into_subscription()))),
      )
    };
    let mut lease = self.start(fetch, filter, replies, ReqMode::Request).await?;
    loop {
      // After admission, keep partial counts even if the driver stops.
      let stopped = lease.changed().await.is_err();
      let status = lease.0.borrow();
      if status.fetch.stop.is_some() || status.fetch.report.end.is_some() {
        return Ok(status.clone());
      }
      if stopped {
        let mut partial = status.clone();
        partial.fetch.stop = Some(FetchStop::Cancelled);
        return Ok(partial);
      }
    }
  }

  async fn start(
    &self,
    fetch: BoundedRelayFetch<FetchError<S>>,
    filter: Filter,
    replies: BoxStream<Result<ReadReply, FetchError<S>>>,
    mode: ReqMode,
  ) -> Result<Live<FetchError<S>>, ReadError> {
    let (status, rx) = watch::channel(ReadStatus {
      fetch,
      oldest: None,
      eose_revision: None,
    });
    let read = Active {
      status: Arc::new(status),
      replies,
      filter,
      mode,
    };
    self.call(|reply| Command::Start(read, reply)).await??;
    Ok(Live(rx))
  }
}

enum ReadReply {
  Unmeasured(SubscriptionEvent),
  Measured(RequestEvent, Option<usize>, FetchLimits),
}

struct Active<E> {
  status: Arc<watch::Sender<ReadStatus<E>>>,
  replies: BoxStream<Result<ReadReply, E>>,
  filter: Filter,
  mode: ReqMode,
}

impl<E> Active<E> {
  async fn next(mut self) -> Option<(Self, Result<ReadReply, E>)> {
    let item = tokio::select! {
      biased;
      _ = self.status.closed() => return None,
      item = self.replies.next() => item?,
    };
    Some((self, item))
  }

  fn apply(
    &self,
    item: Result<ReadReply, E>,
    store: &mut EventStore,
    now: &impl Fn() -> u64,
  ) -> bool
  where
    E: Clone,
  {
    if self.status.is_closed() {
      return false;
    }
    let mut status = self.status.borrow().clone();
    let item = match item {
      Ok(ReadReply::Measured(reply, bytes, limits)) => {
        if !status.fetch.admit(limits, &reply, bytes) {
          self.status.send_replace(status);
          return false;
        }
        Ok(reply.into_subscription())
      }
      Ok(ReadReply::Unmeasured(reply)) => Ok(reply),
      Err(error) => Err(error),
    };
    let report = &mut status.fetch.report;
    let mut keep = true;
    match item {
      Ok(SubscriptionEvent::Event(event)) => {
        let time = event.created_at;
        let accepted = report.accepted;
        report.ingest(store, std::slice::from_ref(&self.filter), event, now());
        if report.accepted > accepted && self.mode == ReqMode::Request {
          status.oldest = Some(status.oldest.map_or(time, |old| old.min(time)));
        }
      }
      Ok(SubscriptionEvent::Eose) => {
        status.eose_revision.get_or_insert(store.revision());
        report.end = Some(FetchEnd::Eose);
        keep = self.mode == ReqMode::Subscribe;
      }
      Ok(SubscriptionEvent::UndecodableEvent(_)) => report.undecodable += 1,
      Ok(SubscriptionEvent::Closed { message }) => {
        report.end = Some(FetchEnd::Closed { message });
        keep = false;
      }
      Err(error) => {
        report.end = Some(FetchEnd::Failed(error));
        keep = false;
      }
    }
    self.status.send_replace(status);
    keep
  }
}

async fn drive<E: Clone>(
  mut store: EventStore,
  max_reads: Capacity,
  now: impl Fn() -> u64,
  mut commands: mpsc::Receiver<Command<E>>,
  revision: watch::Sender<u64>,
  stop: Shutdown,
) -> EventStore {
  let mut active = FuturesUnordered::new();
  let mut leases: Vec<Weak<watch::Sender<ReadStatus<E>>>> = Vec::new();
  let reads = max_reads.get();
  while !stop.is_shutdown() {
    // A hot scripted transport can be ready on every poll. Give sibling
    // tasks a turn even if the transport never touches a Tokio resource.
    tokio::task::consume_budget().await;
    tokio::select! {
      _ = stop.cancelled() => break,
      command = commands.recv() => match command {
        None => break,
        Some(Command::Import(event, reply)) => {
          if !reply.is_closed() && !stop.is_shutdown() {
            let before = store.revision();
            let outcome = store.insert(event, None, now());
            if before != store.revision() {
              revision.send_replace(store.revision());
            }
            // Admission is synchronous; a departed caller cannot undo it.
            let _ = reply.send(outcome);
          }
        }
        Some(Command::Profile(key, reply)) => {
          // A canceled caller no longer needs a result or a new watch.
          if !reply.is_closed() {
            let _ = reply.send(store.watch_profile(&key));
          }
        }
        Some(Command::Changes(reply)) => {
          if !reply.is_closed() {
            let _ = reply.send(store.changes().1);
          }
        }
        Some(Command::Timeline(filter, size, reply)) => {
          if !reply.is_closed() {
            let _ = reply.send(store.timeline(&filter, size));
          }
        }
        Some(Command::Start(read, reply)) => {
          if reply.is_closed() {
            continue;
          }
          // Count leases, not pending futures: a read whose last lease was
          // just dropped frees its slot before the driver polls it again.
          leases.retain(|lease| lease.upgrade().is_some_and(|s| !s.is_closed()));
          if leases.len() >= reads {
            let _ = reply.send(Err(ReadError::Busy));
          } else if reply.send(Ok(())).is_ok() {
            // Keep unreaped reads below the cap. Each has no lease and was
            // woken when its lease dropped, so this wait ends promptly.
            while active.len().saturating_sub(leases.len()) >= reads {
              if let Some(stale @ Some(_)) = active.next().await {
                if let Some(read) = step(stale, &mut store, &now, &revision) {
                  active.push(read.next());
                }
                // A live read can be ready ahead of canceled reads. Yield
                // after its input, but keep cancellation-only reaping immediate.
                tokio::task::yield_now().await;
              }
            }
            leases.push(Arc::downgrade(&read.status));
            active.push(read.next());
          }
        }
      },
      Some(result) = active.next(), if !active.is_empty() => {
        if let Some(read) = step(result, &mut store, &now, &revision) {
          active.push(read.next());
        }
        // Give lease monitors a turn between synchronous event applies.
        tokio::task::yield_now().await;
      }
    }
  }
  store
}

/// Apply one reply and return the read if it stays open. `None` means the
/// last lease was dropped.
fn step<E: Clone>(
  result: Option<(Active<E>, Result<ReadReply, E>)>,
  store: &mut EventStore,
  now: &impl Fn() -> u64,
  revision: &watch::Sender<u64>,
) -> Option<Active<E>> {
  let (read, item) = result?;
  let before = store.revision();
  let keep = read.apply(item, store, now);
  if before != store.revision() {
    revision.send_replace(store.revision());
  }
  keep.then_some(read)
}
