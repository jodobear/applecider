//! Bounded shared delivery. Only queue bookkeeping runs under the lock.
//! Tokio broadcast can call user Clone and Drop while holding a slot lock.
//! Either callback can synchronously retire another reader of that slot.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;

// T need only be Send. Contention between clones must yield, including when a
// clone polls another view on the same thread.
pub(super) type Value<T> = Arc<tokio::sync::Mutex<T>>;

pub(super) fn value<T>(item: T) -> Value<T> {
  Arc::new(tokio::sync::Mutex::new(item))
}

type Wait<T> = Pin<Box<dyn Future<Output = tokio::sync::OwnedMutexGuard<T>> + Send + Sync>>;

pub(super) enum Pending<T> {
  Value(Value<T>),
  Waiting(Wait<T>),
}

impl<T: Clone + Send + 'static> Pending<T> {
  pub(super) fn poll_clone(&mut self, cx: &mut Context<'_>) -> Poll<T> {
    if let Self::Value(item) = self {
      if let Ok(value) = item.try_lock() {
        return Poll::Ready(value.clone());
      }
      *self = Self::Waiting(Box::pin(item.clone().lock_owned()));
    }
    let Self::Waiting(wait) = self else {
      unreachable!()
    };
    wait.as_mut().poll(cx).map(|value| value.clone())
  }
}

struct Queue<T> {
  readers: usize,
  tail: u64,
  // Ordered by publication. A reader owes every slot from its cursor onward.
  slots: VecDeque<(Value<T>, usize)>,
}

pub(super) struct Sender<T> {
  capacity: usize,
  queue: Arc<Mutex<Queue<T>>>,
  changed: watch::Sender<()>,
}

impl<T> Sender<T> {
  pub(super) fn new(capacity: usize) -> Arc<Self> {
    Arc::new(Self {
      // Match the previous broadcast channel's lag boundary.
      capacity: capacity.next_power_of_two(),
      queue: Arc::new(Mutex::new(Queue {
        readers: 0,
        tail: 0,
        slots: VecDeque::new(),
      })),
      changed: watch::channel(()).0,
    })
  }

  pub(super) fn subscribe(&self) -> Receiver<T> {
    let mut queue = self.queue.lock().unwrap();
    queue.readers += 1;
    Receiver {
      queue: self.queue.clone(),
      next: queue.tail,
      changed: WatchStream::from_changes(self.changed.subscribe()),
    }
  }

  // The caller commits replay and publication together, then releases the
  // generation lock before dropping the evicted value or waking any reader.
  pub(super) fn push(&self, item: Value<T>) -> Option<Value<T>> {
    let mut queue = self.queue.lock().unwrap();
    let readers = queue.readers;
    if readers == 0 {
      return Some(item);
    }
    let old = if queue.slots.len() == self.capacity {
      queue.slots.pop_front()
    } else {
      None
    };
    queue.slots.push_back((item, readers));
    queue.tail += 1;
    old.map(|(item, _)| item)
  }

  pub(super) fn wake(&self) {
    self.changed.send_replace(());
  }
}

pub(super) struct Receiver<T> {
  queue: Arc<Mutex<Queue<T>>>,
  next: u64,
  pub(super) changed: WatchStream<()>,
}

impl<T> Receiver<T> {
  pub(super) fn read(&mut self) -> Result<Option<Value<T>>, u64> {
    let mut queue = self.queue.lock().unwrap();
    let first = queue.tail - queue.slots.len() as u64;
    if self.next < first {
      let missed = first - self.next;
      self.next = first;
      return Err(missed);
    }
    let index = (self.next - first) as usize;
    let Some((item, remaining)) = queue.slots.get_mut(index) else {
      return Ok(None);
    };
    self.next += 1;
    *remaining -= 1;
    if *remaining == 0 {
      // Every reader of an older item also received this one.
      debug_assert_eq!(index, 0);
      Ok(Some(queue.slots.pop_front().unwrap().0))
    } else {
      Ok(Some(item.clone()))
    }
  }
}

impl<T> Drop for Receiver<T> {
  fn drop(&mut self) {
    let mut queue = self.queue.lock().unwrap();
    queue.readers -= 1;
    let first = queue.tail - queue.slots.len() as u64;
    for (_, readers) in queue
      .slots
      .iter_mut()
      .skip(self.next.saturating_sub(first) as usize)
    {
      *readers -= 1;
    }
    let count = queue
      .slots
      .iter()
      .take_while(|(_, readers)| *readers == 0)
      .count();
    let retired: Vec<_> = queue.slots.drain(..count).collect();
    drop(queue);
    drop(retired);
  }
}

#[cfg(test)]
mod tests {
  use super::{Pending, Sender, value};
  use std::sync::{Arc, Mutex};
  use std::task::{Context, Wake, Waker};

  #[test]
  fn competing_clone_can_be_dropped_by_its_own_wake() {
    struct Retire(Mutex<Option<Pending<u8>>>);
    impl Wake for Retire {
      fn wake(self: Arc<Self>) {
        let pending = self.0.lock().unwrap().take();
        drop(pending);
      }
    }
    let item = value(7);
    let cloning = item.try_lock().unwrap();
    let retire = Arc::new(Retire(Mutex::new(None)));
    let waker = Waker::from(retire.clone());
    let mut pending = Pending::Value(item.clone());
    assert!(
      pending
        .poll_clone(&mut Context::from_waker(&waker))
        .is_pending()
    );
    *retire.0.lock().unwrap() = Some(pending);
    drop(cloning);
    assert!(retire.0.lock().unwrap().is_none());
    assert_eq!(*item.try_lock().unwrap(), 7);
  }

  #[test]
  fn retiring_a_lagged_reader_releases_only_fully_consumed_slots() {
    let tx = Sender::new(3);
    let mut fast = tx.subscribe();
    let mut slow = tx.subscribe();
    for n in 0..9 {
      drop(tx.push(value(n)));
      assert_eq!(*fast.read().unwrap().unwrap().try_lock().unwrap(), n);
    }
    assert_eq!(slow.read().unwrap_err(), 5);
    let mut joining = tx.subscribe();
    drop(tx.push(value(9)));
    drop(slow);
    assert_eq!(*joining.read().unwrap().unwrap().try_lock().unwrap(), 9);
    assert_eq!(*fast.read().unwrap().unwrap().try_lock().unwrap(), 9);
    assert!(tx.queue.lock().unwrap().slots.is_empty());
  }
}
