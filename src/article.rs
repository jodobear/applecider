//! Metadata projection for NIP-23 long-form articles.

use crate::Event;

const LONG_FORM_ARTICLE: u64 = 30_023;

/// Title and publication time borrowed or derived from a long-form event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Article<'a> {
  title: &'a str,
  published_at: u64,
}

impl<'a> Article<'a> {
  /// Reads a kind-30023 event with a title value and nonempty content.
  ///
  /// The first tag of each name takes precedence. An empty title is a value.
  /// The publication tag must contain decimal seconds within `u64` range,
  /// with an optional leading `+`. A missing tag, negative value, radix
  /// prefix, or trailing text falls back to the event timestamp. For author
  /// and event ID checks, use [`VerifiedEvent`](crate::VerifiedEvent).
  pub fn parse(event: &'a Event) -> Option<Self> {
    if event.kind != LONG_FORM_ARTICLE || event.content.is_empty() {
      return None;
    }
    let first_value = |name: &str| {
      event
        .tags
        .iter()
        .find(|tag| tag.first().is_some_and(|key| key == name))
        .and_then(|tag| tag.get(1))
        .map(String::as_str)
    };
    Some(Self {
      title: first_value("title")?,
      published_at: first_value("published_at")
        .and_then(|value| value.parse().ok())
        .unwrap_or(event.created_at),
    })
  }

  /// The first title tag's value.
  pub fn title(&self) -> &'a str {
    self.title
  }

  /// The publication timestamp in Unix seconds.
  pub fn published_at(&self) -> u64 {
    self.published_at
  }
}
