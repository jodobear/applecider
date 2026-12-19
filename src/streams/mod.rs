//! Base traits and primitives for read-only and duplex streams.
//!
//! This is the bottom layer of the crate and depends on nothing else in it.
//! Everything above — [`transport`](crate::transport) and
//! [`relay`](crate::relay) — is an implementation of, or a transformer over,
//! the contracts defined here.
//!
//! **Views** — a single consumer reading values:
//!
//! | Primitive | Role |
//! |-----------|------|
//! | [`BoxStream`] | one read-only view, with its concrete type erased |
//! | [`StreamError`] | a bounded view reporting the values it lost |
//!
//! **Hot sources** — shared feeds that hand out views:
//!
//! | Primitive | A view opened now receives |
//! |-----------|---------------------------|
//! | `Multicast` | only values sent from now on |
//! | `Latest` | the latest value at first poll, then updates that may skip intermediate states |
//! | `Replay` | up to `n` retained values, then live updates subject to lag |
//!
//! **Contracts** — what a shared handle offers:
//!
//! | Primitive | Role |
//! |-----------|------|
//! | [`Source`] | the read half: hands out independent views |
//! | [`Sender`] | the write half: accepts values from any holder |
//! | [`SendError`] | the write half's failure modes |
//! | [`Duplex`] | both halves of one feed, plus shutdown |
//! | [`Multiplex`] | a type-preserving transformer over any [`Duplex`] |
//! | [`Driver`] | the explicit future that makes an inert handle run |
//! | [`Shutdown`] | synchronous, cloneable, permanent driver stop control |
//!
//! Four conventions run through all of it.
//!
//! - **Handles are inert.** Constructing a handle starts nothing. A separate
//!   [`Driver`] future owns the real work, and the application decides where it
//!   runs. Views are windows onto what that driver publishes.
//! - **Shutdown is a signal, cleanup is awaited.** Calling
//!   [`Shutdown::shutdown`] never waits for or enters a bounded work queue.
//!   Await the separately owned [`Driver`] to confirm its resources and
//!   observable queued work have been resolved.
//! - **Reading and writing are separate.** [`Source`] and [`Sender`] are
//!   independent traits. A caller that only subscribes never sees the write
//!   half, and a caller that only sends never opens a view.
//! - **Piping preserves the parent.** A transformer consumes the values it
//!   understands and replaces them with richer ones; anything it does not
//!   understand passes through as a parent value with its concrete type intact,
//!   so no layer erases the one below it.

mod driver;
mod multicast;
mod operation;
mod operators;
mod read;
pub mod share;
mod transform;
mod write;

pub use driver::{Driver, DriverError, DriverStopped, Shutdown};
pub(crate) use driver::{deadline_after, wait_until};
pub(crate) use multicast::{Latest, Multicast, Replay};
pub(crate) use operation::Step;
pub use operation::{Operation, OperationSpec};
pub use operators::{
  SharedOperationSpec, Tagged, TaggedMerge, combine_latest, dedup_lru_by, distinct_until_changed,
  factory_complete_when, factory_repeat, factory_retry, factory_tap, factory_timeout, ignore_lag,
  retry, share, share_replay, start_with, switch_map, tap, with_latest_from,
};
pub use read::{
  AdmissionError, BoxStream, Capacity, CapacityError, Source, StreamError, strict_on_lag,
};
pub use share::{ResetPolicy, ShareConfig, ShareError, ShareHost, Shared, SharedView};
pub use transform::{Multiplex, MultiplexEvent, MultiplexParent};
pub use write::{Duplex, SendCleanup, SendError, Sender};
