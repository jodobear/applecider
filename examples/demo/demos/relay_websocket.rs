use super::relay_common::{printable, short_id, stamp, url_host};
use futures_util::StreamExt;
use rustic_applesauce::Filter;
use rustic_applesauce::relay::{Nip01Codec, Relay, RelayOperationError, SubscriptionEvent};
use rustic_applesauce::transport::{
  BackoffState, ConnectionConfig, ConnectionState, ManagedSocket, ManagedSocketEvent,
  managed_socket,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub async fn run(url: Option<String>, seconds: Option<u64>) {
  let url = url.unwrap_or_else(|| "wss://nos.lol".into());
  println!("=== live reconnecting subscription: {} ===", url_host(&url));
  println!("[demo] one REQ per transport session; a lost session re-subscribes after backoff");

  let (socket, driver) = match managed_socket(url, ConnectionConfig::default()) {
    Ok(stack) => stack,
    Err(error) => {
      eprintln!("[demo] WebSocket setup failed: {error}");
      return;
    }
  };
  let driver = tokio::spawn(driver);
  let started = Instant::now();

  // Lifecycle is watched, not driven: `state` creates no connection demand, so
  // the reconnect it reports is the one the subscription itself asked for.
  let states = tokio::spawn(report_states(socket.clone(), started));
  let cooldowns = tokio::spawn(report_backoff(socket.clone(), started));

  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(3),
    ..Filter::default()
  };

  let sessions = Arc::new(AtomicUsize::new(0));
  let events = Arc::new(AtomicUsize::new(0));

  // `retry` re-activates the inert subscription factory, which allocates a new
  // subscription id and sends a fresh REQ. The re-sent REQ waits for the
  // transport to reopen, so the connection layer's backoff paces the retries.
  let subscription = relay
    .subscribe(vec![filter])
    .tap(
      {
        let sessions = Arc::clone(&sessions);
        move |item| {
          if let Err(error) = item {
            let session = sessions.fetch_add(1, Ordering::Relaxed) + 1;
            println!(
              "[sub {}] session {session} ended: {}",
              stamp(started.elapsed()),
              printable(error)
            );
          }
        }
      },
      || {},
      || {},
    )
    .retry(usize::MAX, is_session_loss);

  let mut live = Box::pin(subscription.activate());
  let consume = async {
    while let Some(item) = live.next().await {
      let at = stamp(started.elapsed());
      match item {
        Ok(SubscriptionEvent::Event(event)) => {
          events.fetch_add(1, Ordering::Relaxed);
          println!(
            "[sub {at}] event kind={} id={} content={:?}",
            event.kind,
            short_id(&event.id),
            event.snippet(64)
          );
        }
        Ok(SubscriptionEvent::Eose) => {
          println!("[sub {at}] EOSE — stored events done, live from here")
        }
        Ok(SubscriptionEvent::Closed { message }) => {
          println!("[sub {at}] CLOSED: {}", printable(message))
        }
        Ok(SubscriptionEvent::UndecodableEvent(error)) => {
          println!("[sub {at}] undecodable event: {}", printable(error))
        }
        Ok(other) => println!("[sub {at}] {other:?}"),
        Err(error) => println!("[sub {at}] unrecoverable: {}", printable(error)),
      }
    }
  };

  tokio::select! {
    () = consume => println!("[demo] subscription ended on its own"),
    _ = tokio::signal::ctrl_c() => println!("[demo] interrupted"),
    () = deadline(seconds) => println!("[demo] ran for the requested {} seconds", seconds.unwrap_or(0)),
  }

  // Dropping the operation sends CLOSE and releases the connection demand that
  // was keeping the socket open.
  drop(live);
  println!(
    "[demo] {} events across {} session(s)",
    events.load(Ordering::Relaxed),
    sessions.load(Ordering::Relaxed) + 1
  );

  relay.shutdown();
  let _ = states.await;
  cooldowns.abort();
  match driver.await {
    Ok(Ok(())) => println!("[driver] stopped cleanly"),
    Ok(Err(error)) => println!("[driver] {error}"),
    Err(error) => println!("[driver] task failed: {error}"),
  }
}

/// Classifies the failures that end one transport session but leave the
/// subscription worth re-establishing on the next one.
///
/// Lag is deliberately excluded: dropped values are correctness-relevant and
/// must surface rather than be papered over by a silent re-subscribe.
fn is_session_loss(error: &RelayOperationError<ManagedSocketEvent>) -> bool {
  matches!(
    error,
    RelayOperationError::Transport(_) | RelayOperationError::ReplyViewExhausted
  )
}

/// Prints the socket-construction cooldown that paces reconnect attempts.
///
/// The lifecycle stream reports `Dormant` across a cooldown, so without this
/// the wait before the next attempt would be visible only as a gap in the log.
async fn report_backoff(socket: ManagedSocket, started: Instant) {
  let mut cooldowns = socket.backoff_state();
  while let Some(state) = cooldowns.next().await {
    if let BackoffState::CoolingDown {
      failed_attempts,
      retry_at,
      cause,
    } = state
    {
      println!(
        "[conn {}] cooling down {:?} after {failed_attempts} failed attempt(s): {}",
        stamp(started.elapsed()),
        retry_at.saturating_duration_since(tokio::time::Instant::now()),
        printable(cause)
      );
    }
  }
}

/// Prints every connection lifecycle transition until the driver stops.
async fn report_states(socket: ManagedSocket, started: Instant) {
  let mut states = socket.state();
  while let Some(state) = states.next().await {
    let at = stamp(started.elapsed());
    match state {
      ConnectionState::Dormant => println!("[conn {at}] dormant"),
      ConnectionState::Connecting { attempt } => {
        println!("[conn {at}] connecting (attempt {attempt})")
      }
      ConnectionState::Open => println!("[conn {at}] open"),
      ConnectionState::KeepingAlive { .. } => println!("[conn {at}] keeping alive"),
      ConnectionState::BackingOff {
        attempt,
        retry_at,
        error,
      } => println!(
        "[conn {at}] backing off {:?} after attempt {attempt}: {}",
        retry_at.saturating_duration_since(tokio::time::Instant::now()),
        printable(error)
      ),
      ConnectionState::ShuttingDown => println!("[conn {at}] shutting down"),
      ConnectionState::Stopped => {
        println!("[conn {at}] stopped");
        return;
      }
    }
  }
}

/// Waits for the optional run duration, or forever when none was requested.
async fn deadline(seconds: Option<u64>) {
  match seconds {
    Some(seconds) => tokio::time::sleep(Duration::from_secs(seconds)).await,
    None => std::future::pending().await,
  }
}
