//! Browser-only adapter fixture. JS resources stay on the host thread; shared
//! streams carry bounded Rust channels. No native networking or Tokio reactor.
use crate::event::{Filter, VerifiedEvent};
use crate::streams::{BoxStream, ResetPolicy, ShareConfig, ShareHost, Shared};
use crate::wire::{ClientMessage, RelayMessage, decode_relay_message};
use futures_util::{FutureExt, StreamExt};
use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};

#[wasm_bindgen(inline_js = "
const sockets = new Map();
const timers = new Set();
let next = 0;
export function socketStart(url, req, callback) {
  const id = ++next;
  const ws = new WebSocket(url);
  sockets.set(id, ws);
  ws.onopen = () => ws.send(req);
  ws.onmessage = event => callback(event.data);
  ws.onerror = () => callback('error');
  ws.onclose = () => callback('closed');
  return id;
}
const closing = new Set();
export function socketStop(id) {
  const ws = sockets.get(id);
  if (!ws) return Promise.resolve();
  ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
  if (ws.readyState === WebSocket.CLOSED) {
    sockets.delete(id);
    return Promise.resolve();
  }
  const done = new Promise(resolve => {
    ws.onclose = () => { ws.onclose = null; sockets.delete(id); resolve(); };
    ws.close();
  });
  closing.add(done);
  return done.finally(() => closing.delete(done));
}
export function socketDrain() { return Promise.all([...closing]); }
export function socketCount() { return sockets.size; }
export function timerStart(ms, callback) {
  const id = setTimeout(() => { timers.delete(id); callback(); }, ms);
  timers.add(id);
  return id;
}
export function timerStop(id) { clearTimeout(id); timers.delete(id); }
export function timerCount() { return timers.size; }
export function turn() { return new Promise(resolve => setTimeout(resolve, 0)); }
")]
extern "C" {
  #[wasm_bindgen(js_name = socketStart)]
  fn socket_start(url: &str, req: &str, callback: &Closure<dyn FnMut(String)>) -> u32;
  #[wasm_bindgen(js_name = socketStop)]
  fn socket_stop(id: u32) -> js_sys::Promise;
  #[wasm_bindgen(js_name = socketDrain)]
  fn socket_drain() -> js_sys::Promise;
  #[wasm_bindgen(js_name = socketCount)]
  fn socket_count() -> u32;
  #[wasm_bindgen(js_name = timerStart)]
  fn timer_start(ms: u32, callback: &Closure<dyn FnMut()>) -> i32;
  #[wasm_bindgen(js_name = timerStop)]
  fn timer_stop(id: i32);
  #[wasm_bindgen(js_name = timerCount)]
  fn timer_count() -> u32;
  fn turn() -> js_sys::Promise;
}

struct Cancel(Option<oneshot::Sender<()>>);
impl Drop for Cancel {
  fn drop(&mut self) {
    if let Some(sender) = self.0.take() {
      let _ = sender.send(());
    }
  }
}

fn host() -> ShareHost {
  ShareHost::new(spawn_local, sleep)
}

fn sleep(duration: Duration) -> futures_util::future::BoxFuture<'static, ()> {
  let (done, completed) = oneshot::channel();
  let (cancel, cancelled) = oneshot::channel();
  spawn_local(async move {
    let mut done = Some(done);
    let callback = Closure::new(move || {
      if let Some(done) = done.take() {
        let _ = done.send(());
      }
    });
    // This fixture only accepts short timers; avoid browser i32 wrapping.
    let ms = u32::try_from(duration.as_nanos().div_ceil(1_000_000)).unwrap();
    assert!(ms <= i32::MAX as u32);
    let id = timer_start(ms, &callback);
    cancelled.await.ok();
    timer_stop(id);
    drop(callback);
  });
  let guard = Cancel(Some(cancel));
  Box::pin(async move {
    let _guard = guard;
    completed.await.unwrap();
  })
}

fn profile_source(
  generation: usize,
  rejected: Arc<AtomicUsize>,
) -> BoxStream<Result<VerifiedEvent, &'static str>> {
  let filter =
    serde_json::from_value(serde_json::json!({"authors": [crate::fixtures::ALICE], "kinds": [0]}))
      .unwrap();
  source(
    "ws://127.0.0.1:18765",
    format!("browser-{generation}"),
    filter,
    rejected,
  )
}

fn source(
  url: &str,
  id: String,
  filter: Filter,
  rejected: Arc<AtomicUsize>,
) -> BoxStream<Result<VerifiedEvent, &'static str>> {
  let url = url.to_owned();
  let req = ClientMessage::Req {
    id: id.clone(),
    filters: vec![filter.clone()],
  }
  .to_json()
  .unwrap();
  let (sender, receiver) = mpsc::channel(16);
  let (cancel, cancelled) = oneshot::channel();
  let (failed, failure) = oneshot::channel();
  spawn_local(async move {
    let mut failed = Some(failed);
    let callback = Closure::new(move |message: String| {
      if sender.try_send(message).is_err()
        && let Some(failed) = failed.take()
      {
        let _ = failed.send(());
      }
    });
    let socket = socket_start(&url, &req, &callback);
    let _ = futures_util::future::select(cancelled, failure).await;
    JsFuture::from(socket_stop(socket)).await.unwrap();
    drop(callback);
  });
  let guard = Cancel(Some(cancel));
  Box::pin(async_stream::stream! {
    let _guard = guard;
    let mut receiver = receiver;
    while let Some(raw) = receiver.recv().await {
      if raw == "closed" { yield Err("browser socket closed"); return; }
      if raw == "error" { yield Err("browser socket error"); return; }
      match decode_relay_message(&raw) {
        Ok(RelayMessage::Event { id: reply, event }) => {
          if reply != id || !filter.matches(&event) {
            rejected.fetch_add(1, Ordering::SeqCst);
            continue;
          }
          // Preserve signed payload; rust-nostr owns ID/signature verification.
          match VerifiedEvent::try_from(event) {
            Ok(event) => yield Ok(event),
            Err(_) => { rejected.fetch_add(1, Ordering::SeqCst); }
          }
        }
        Ok(RelayMessage::Eose { id: reply }) if reply == id => {
          // Keep live source active after EOSE.
        }
        Ok(_) => {}
        Err(_) => { yield Err("invalid browser relay frame"); return; }
      }
    }
    yield Err("browser callback channel closed or overflowed");
  })
}

async fn settle() {
  JsFuture::from(turn()).await.unwrap();
  JsFuture::from(socket_drain()).await.unwrap();
}

#[wasm_bindgen_test::wasm_bindgen_test]
async fn websocket_verified_delivery_siblings_suspend_resume_and_cleanup() {
  let opens = Arc::new(AtomicUsize::new(0));
  let counted = opens.clone();
  let rejected = Arc::new(AtomicUsize::new(0));
  let counted_rejected = rejected.clone();
  let shared = Shared::with_host(
    move || {
      profile_source(
        counted.fetch_add(1, Ordering::SeqCst),
        counted_rejected.clone(),
      )
    },
    ShareConfig::new(8)
      .with_replay_latest()
      .with_ref_count_reset(ResetPolicy::Immediate),
    host(),
  )
  .unwrap();
  assert_eq!(socket_count(), 0);
  let mut cli = shared.events();
  let mut tui = shared.events();
  assert!(cli.next().now_or_never().is_none());
  assert!(tui.next().now_or_never().is_none());
  let first = cli.next().await.unwrap().unwrap();
  assert_eq!(
    first.as_event().id,
    crate::fixtures::id(crate::fixtures::OLD_41)
  );
  assert_eq!(
    tui.next().await.unwrap().unwrap().as_event().id,
    first.as_event().id
  );
  assert_eq!(
    first.as_event().content,
    crate::fixtures::event(crate::fixtures::OLD_41).content
  );
  let mut store = crate::store::EventStore::new();
  let mut profile = store.watch_profile(crate::fixtures::ALICE).unwrap();
  assert!(profile.next().await.unwrap().current.is_none());
  store.insert(first.clone(), None, crate::fixtures::NOW);
  assert_eq!(
    profile.next().await.unwrap().current.unwrap().as_event().id,
    first.as_event().id
  );
  drop(cli);
  assert_eq!(opens.load(Ordering::SeqCst), 1);
  assert_eq!(socket_count(), 1);
  let update = tui.next().await.unwrap().unwrap();
  assert_eq!(
    update.as_event().id,
    crate::fixtures::id(crate::fixtures::HIGH_42)
  );
  store.insert(update.clone(), None, crate::fixtures::NOW);
  assert_eq!(
    profile.next().await.unwrap().current.unwrap().as_event().id,
    update.as_event().id
  );
  // Navigate away, preserving sibling; late view reuses same projection input.
  let mut returning = shared.events();
  assert_eq!(
    returning.next().await.unwrap().unwrap().as_event().id,
    update.as_event().id
  );
  drop(returning);
  drop(tui); // Host suspend releases all demand and socket callbacks.
  settle().await;
  assert_eq!(socket_count(), 0);
  let mut resumed = shared.events();
  let next = resumed.next().await.unwrap().unwrap();
  assert_eq!(
    next.as_event().id,
    crate::fixtures::id(crate::fixtures::LOW_42)
  );
  store.insert(next.clone(), None, crate::fixtures::NOW);
  assert_eq!(
    profile.next().await.unwrap().current.unwrap().as_event().id,
    next.as_event().id
  );
  assert_eq!(opens.load(Ordering::SeqCst), 2);
  assert_eq!(rejected.load(Ordering::SeqCst), 6);
  drop(resumed);
  settle().await;
  assert_eq!(socket_count(), 0);
  assert_eq!(timer_count(), 0);
}

#[wasm_bindgen_test::wasm_bindgen_test]
async fn browser_timer_reset_cancels_source_and_stale_timer_preserves_new_demand() {
  let opens = Arc::new(AtomicUsize::new(0));
  let counted = opens.clone();
  let rejected = Arc::new(AtomicUsize::new(0));
  let counted_rejected = rejected.clone();
  let shared = Shared::with_host(
    move || {
      profile_source(
        counted.fetch_add(1, Ordering::SeqCst),
        counted_rejected.clone(),
      )
    },
    ShareConfig::new(8)
      .with_replay_latest()
      .with_ref_count_reset(ResetPolicy::Delayed(Duration::from_millis(20))),
    host(),
  )
  .unwrap();
  let mut view = shared.events();
  view.next().await.unwrap().unwrap();
  drop(view);
  let mut sibling = shared.events();
  sibling.next().await.unwrap().unwrap();
  sleep(Duration::from_millis(40)).await;
  assert_eq!(socket_count(), 1);
  let mut late = shared.events();
  late.next().await.unwrap().unwrap();
  drop(late);
  drop(sibling);
  sleep(Duration::from_millis(40)).await;
  settle().await;
  assert_eq!(socket_count(), 0);
  assert_eq!(opens.load(Ordering::SeqCst), 1);
  assert_eq!(timer_count(), 0);
}

#[wasm_bindgen_test::wasm_bindgen_test]
async fn peer_disconnect_ends_generation_and_new_demand_reconnects() {
  let opens = Arc::new(AtomicUsize::new(2));
  let counted = opens.clone();
  let rejected = Arc::new(AtomicUsize::new(0));
  let counted_rejected = rejected.clone();
  let shared = Shared::with_host(
    move || {
      profile_source(
        counted.fetch_add(1, Ordering::SeqCst),
        counted_rejected.clone(),
      )
    },
    ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Immediate),
    host(),
  )
  .unwrap();
  let mut old = shared.events();
  assert_eq!(
    old.next().await.unwrap().unwrap().as_event().id,
    crate::fixtures::id(crate::fixtures::LOW_42)
  );
  assert!(matches!(
    old.next().await,
    Some(Err(crate::streams::ShareError::Source(
      "browser socket closed"
    )))
  ));
  assert!(old.next().await.is_none());
  settle().await;
  assert_eq!(socket_count(), 0);
  let mut replacement = shared.events();
  assert_eq!(
    replacement.next().await.unwrap().unwrap().as_event().id,
    crate::fixtures::id(crate::fixtures::LOW_42)
  );
  drop(old);
  assert_eq!(socket_count(), 1);
  assert_eq!(opens.load(Ordering::SeqCst), 4);
  assert_eq!(rejected.load(Ordering::SeqCst), 6);
  drop(replacement);
  settle().await;
  assert_eq!(socket_count(), 0);
  assert_eq!(timer_count(), 0);
}

#[wasm_bindgen_test::wasm_bindgen_test]
async fn cancellation_before_open_releases_browser_socket_and_callbacks() {
  let rejected = Arc::new(AtomicUsize::new(0));
  let shared = Shared::with_host(
    move || profile_source(0, rejected.clone()),
    ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Immediate),
    host(),
  )
  .unwrap();
  let mut view = shared.events();
  assert!(view.next().now_or_never().is_none());
  drop(view);
  settle().await;
  assert_eq!(socket_count(), 0);
  assert_eq!(timer_count(), 0);
}
