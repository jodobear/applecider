use applecider::relay::RelayCountResponse;
use applecider::streams::{Shutdown, tap};
use futures_util::StreamExt;
use futures_util::stream::once;
use futures_util::task::{ArcWake, waker_ref};
use serde_json::{Value, json};
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

pub(super) fn observe(id: &str) -> Value {
  match id {
    "relay-count-valid" => {
      let response =
        RelayCountResponse::try_from(json!({"count": 0, "approximate": false})).unwrap();
      serde_json::to_value(response).unwrap()
    }
    "relay-count-invalid" => json!([
      RelayCountResponse::try_from(json!({"count": -1})).is_err(),
      RelayCountResponse::try_from(json!({"count": 0.5})).is_err()
    ]),
    "relay-abort-lifecycle" => observe_abort(false),
    "relay-abort-unsubscribe" => observe_abort(true),
    _ => unreachable!("{id}"),
  }
}

#[derive(Default)]
struct WakeCount(AtomicUsize);

impl ArcWake for WakeCount {
  fn wake_by_ref(arc_self: &Arc<Self>) {
    arc_self.0.fetch_add(1, Ordering::Relaxed);
  }
}

fn observe_abort(unsubscribe: bool) -> Value {
  let shutdown = Shutdown::new();
  let next = Cell::new(0);
  let complete = Cell::new(0);
  let mut view = tap(
    once(shutdown.cancelled()),
    |_| next.set(next.get() + 1),
    || complete.set(complete.get() + 1),
    || {},
  );
  let wakes = Arc::new(WakeCount::default());
  let waker = waker_ref(&wakes);
  let mut context = Context::from_waker(&waker);
  assert_eq!(view.poll_next_unpin(&mut context), Poll::Pending);

  if unsubscribe {
    drop(view);
    assert_eq!(Arc::strong_count(&wakes), 1, "drop releases the waker");
    shutdown.shutdown();
    assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
  } else {
    shutdown.shutdown();
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(view.poll_next_unpin(&mut context), Poll::Ready(Some(())));
    shutdown.shutdown();
    assert_eq!(view.poll_next_unpin(&mut context), Poll::Ready(None));
    assert_eq!(view.poll_next_unpin(&mut context), Poll::Ready(None));
  }
  json!([next.get(), complete.get()])
}

#[test]
fn count_payload_validates_optional_fields_and_preserves_extensions() {
  let response = RelayCountResponse::try_from(json!({
    "count": 9_007_199_254_740_991_u64,
    "approximate": true,
    "hll": "AB".repeat(256),
    "vendor": {"sampled": true}
  }))
  .unwrap();
  assert_eq!(response.count(), 9_007_199_254_740_991);
  assert_eq!(response.approximate(), Some(true));
  assert_eq!(response.hll(), Some("ab".repeat(256).as_str()));
  assert_eq!(
    serde_json::to_value(response).unwrap(),
    json!({
      "count": 9_007_199_254_740_991_u64,
      "approximate": true,
      "hll": "ab".repeat(256),
      "vendor": {"sampled": true}
    })
  );

  let response = RelayCountResponse::try_from(json!({"count": 2.0})).unwrap();
  assert_eq!(response.approximate(), None);
  assert_eq!(response.hll(), None);
  assert_eq!(serde_json::to_value(response).unwrap(), json!({"count": 2}));

  for malformed in [
    Value::Null,
    json!([]),
    json!({}),
    json!({"count": "1"}),
    json!({"count": 9_007_199_254_740_992_u64}),
    json!({"count": 1, "approximate": null}),
    json!({"count": 1, "approximate": 0}),
    json!({"count": 1, "hll": null}),
    json!({"count": 1, "hll": "00"}),
    json!({"count": 1, "hll": "zz".repeat(256)}),
  ] {
    assert!(
      RelayCountResponse::try_from(malformed.clone()).is_err(),
      "{malformed}"
    );
  }
}

#[test]
fn dropping_wait_keeps_sibling_and_late_waiters_live() {
  let shutdown = Shutdown::new();
  let mut sibling = Box::pin(once(shutdown.cancelled()));
  let mut dropped = Box::pin(once(shutdown.cancelled()));
  let wakes = Arc::new(WakeCount::default());
  let waker = waker_ref(&wakes);
  let mut context = Context::from_waker(&waker);
  assert_eq!(sibling.poll_next_unpin(&mut context), Poll::Pending);
  assert_eq!(dropped.poll_next_unpin(&mut context), Poll::Pending);
  drop(dropped);
  shutdown.shutdown();
  assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
  assert_eq!(sibling.poll_next_unpin(&mut context), Poll::Ready(Some(())));
  assert_eq!(sibling.poll_next_unpin(&mut context), Poll::Ready(None));

  let mut late = Box::pin(once(shutdown.cancelled()));
  assert_eq!(late.poll_next_unpin(&mut context), Poll::Ready(Some(())));
  assert_eq!(late.poll_next_unpin(&mut context), Poll::Ready(None));
}
