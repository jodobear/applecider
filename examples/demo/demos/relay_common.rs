use futures_util::StreamExt;
use rustic_applesauce::relay::{RelayIdentity, RelayTagged, RequestEvent};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::{Duration, Instant};

/// Aggregate observations collected while draining one finite group request.
#[derive(Debug, Default)]
pub struct GroupRequestSummary {
  /// Elapsed time at the first EOSE from any member, if one arrived.
  pub first_eose: Option<Duration>,
  /// Elapsed time at which the group operation completed on its own.
  pub completed: Duration,
  /// Deduplicated events credited to the relay that delivered each one first.
  pub per_relay: BTreeMap<RelayIdentity, usize>,
  /// Members that reported EOSE before the group request completed.
  pub eosed: BTreeSet<RelayIdentity>,
  /// Total events observed after cross-relay deduplication.
  pub events: usize,
}

/// Prints every provenance-tagged value of a group request until it completes.
///
/// This never breaks on EOSE. A group request keeps yielding for its EOSE
/// grace interval after the first member settles, and terminating early would
/// hide exactly the behavior worth demonstrating.
pub async fn print_group_request<S, T, E>(events: S, started: Instant) -> GroupRequestSummary
where
  S: futures_util::Stream<Item = Result<RelayTagged<RequestEvent, T>, E>>,
  T: Debug,
  E: Debug,
{
  let mut events = Box::pin(events);
  let mut summary = GroupRequestSummary::default();
  while let Some(item) = events.next().await {
    let at = stamp(started.elapsed());
    match item {
      Ok(RelayTagged { relay, outcome }) => {
        let host = relay_host(&relay);
        match outcome {
          Ok(RequestEvent::Event(event)) => {
            summary.events += 1;
            *summary.per_relay.entry(relay.clone()).or_default() += 1;
            println!(
              "[req {at}] {host} event kind={} id={} content={:?}",
              event.kind,
              short_id(&event.id),
              event.snippet(48)
            );
          }
          Ok(RequestEvent::Eose) => {
            summary.first_eose.get_or_insert(started.elapsed());
            summary.eosed.insert(relay.clone());
            println!("[req {at}] {host} EOSE");
          }
          Ok(RequestEvent::Closed { message }) => {
            println!("[req {at}] {host} CLOSED: {}", printable(message))
          }
          Ok(RequestEvent::UndecodableEvent(error)) => {
            println!(
              "[req {at}] {host} undecodable EVENT: {}",
              printable(error.error)
            )
          }
          Ok(other) => println!("[req {at}] {host} unhandled: {other:?}"),
          Err(error) => println!("[req {at}] {host} error: {error:?}"),
        }
      }
      Err(error) => println!("[req {at}] group error: {error:?}"),
    }
  }
  summary.completed = started.elapsed();
  summary
}

/// Formats an elapsed duration as a stable relative timestamp.
pub fn stamp(elapsed: Duration) -> String {
  format!("+{:.2}s", elapsed.as_secs_f64())
}

/// Returns a relay identity without its scheme and root slash for compact log
/// lines. Discovered identities come from peers, so the rest is [`printable`].
pub fn relay_host(relay: &RelayIdentity) -> String {
  let text = relay.as_str();
  let text = text
    .strip_prefix("wss://")
    .or_else(|| text.strip_prefix("ws://"))
    .unwrap_or(text);
  printable(text.strip_suffix('/').unwrap_or(text))
}

/// Names a relay URL from the command line by host and port alone, since its
/// path or query can carry an access token.
pub fn url_host(url: &str) -> String {
  match url::Url::parse(url) {
    Ok(url) if url.has_host() => url[url::Position::BeforeHost..url::Position::AfterPort].into(),
    _ => "an unparsable URL".into(),
  }
}

/// Truncates an event id to a [`printable`] prefix for log lines.
pub fn short_id(id: &str) -> String {
  printable(id.get(..12).unwrap_or(id))
}

/// Renders peer-controlled text for one terminal line. Control characters,
/// including ESC, CR and LF, and the Unicode bidi controls that can reorder
/// the rest of the line print as escapes such as `\u{1b}`. Everything else,
/// including accents, emoji sequences and other scripts, prints as it is;
/// `str::escape_debug` would also escape combining marks and emoji variation
/// selectors.
pub fn printable(text: impl std::fmt::Display) -> String {
  let mut line = String::new();
  for c in text.to_string().chars() {
    let bidi = matches!(
      c,
      '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
    );
    if c.is_control() || bidi {
      line.extend(c.escape_default());
    } else {
      line.push(c);
    }
  }
  line
}

#[cfg(test)]
mod tests {
  use super::{RelayIdentity, printable, relay_host, short_id, url_host};

  #[test]
  fn printable_escapes_terminal_controls_and_keeps_readable_unicode() {
    let lossy = String::from_utf8_lossy(b"bad \xff");
    for (text, expected) in [
      ("\u{1b}[31mred\u{1b}[0m", r"\u{1b}[31mred\u{1b}[0m"),
      (
        "closed\r\nFAKE [demo]\t\u{7}",
        r"closed\r\nFAKE [demo]\t\u{7}",
      ),
      ("\u{9b}31m\u{7f}", r"\u{9b}31m\u{7f}"),
      (
        "\u{202e}esrever \u{2066}x\u{200f}",
        r"\u{202e}esrever \u{2066}x\u{200f}",
      ),
      (
        "café e\u{301} 👍 ❤\u{fe0f} 👩\u{200d}💻 日本語",
        "café e\u{301} 👍 ❤\u{fe0f} 👩\u{200d}💻 日本語",
      ),
      (&*lossy, "bad \u{fffd}"),
    ] {
      assert_eq!(printable(text), expected, "{text:?}");
    }
    let relay = RelayIdentity::try_new("ws://127.0.0.1:47811/\u{1b}[2J?t=\u{202e}").unwrap();
    assert_eq!(relay_host(&relay), r"127.0.0.1:47811/\u{1b}[2J?t=\u{202e}");
    assert_eq!(
      short_id("\u{1b}[31m\u{202e}abcbbbb"),
      r"\u{1b}[31m\u{202e}abcb"
    );
  }

  #[test]
  fn url_host_drops_credentials_path_and_query() {
    for (url, expected) in [
      ("wss://nos.lol", "nos.lol"),
      (
        "wss://user:dummy@relay.example:4443/feed?token=SECRET",
        "relay.example:4443",
      ),
      ("wss://relay.example/SECRET/", "relay.example"),
      ("wss://relay.example/?token=SECRET x\u{1b}", "relay.example"),
      ("not a URL SECRET", "an unparsable URL"),
    ] {
      assert_eq!(url_host(url), expected, "{url}");
    }
  }
}
