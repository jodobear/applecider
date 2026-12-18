use futures_util::StreamExt;
use rustic_applesauce::relay::{GroupOperationError, RelayIdentity, RelayTagged, RequestEvent};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::{Duration, Instant};

/// Aggregate observations collected while draining one finite group request.
#[derive(Debug, Default)]
pub struct GroupRequestSummary {
  /// Elapsed time at the first EOSE from any member, if one arrived.
  pub first_eose: Option<Duration>,
  /// Elapsed time when the group request stream ended, including errors.
  pub completed: Duration,
  /// Deduplicated events credited to the relay that delivered each one first.
  pub per_relay: BTreeMap<RelayIdentity, usize>,
  /// Members that reported EOSE before the group request completed.
  pub eosed: BTreeSet<RelayIdentity>,
  /// Members whose CLOSED reply was observed, independently of EOSE/errors.
  pub closed: BTreeSet<RelayIdentity>,
  /// Members with an observed inner error, including child request timeouts.
  pub errored: BTreeSet<RelayIdentity>,
  /// Outer group errors observed, including a whole-group timeout.
  pub group_errors: usize,
  /// Configured duration carried by an observed whole-group timeout error.
  pub timeout: Option<Duration>,
  /// Total events observed after cross-relay deduplication.
  pub events: usize,
}

/// Prints every provenance-tagged value of a group request until it completes.
///
/// Drains through EOF after EOSE, retaining later CLOSED replies and errors.
/// Observations do not establish which completion condition ended the stream.
pub async fn print_group_request<S, T, E>(events: S, started: Instant) -> GroupRequestSummary
where
  S: futures_util::Stream<Item = Result<RelayTagged<RequestEvent, T>, GroupOperationError<E>>>,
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
            summary.closed.insert(relay);
            println!("[req {at}] {host} CLOSED: {}", printable(message))
          }
          Ok(RequestEvent::UndecodableEvent(error)) => {
            println!(
              "[req {at}] {host} undecodable EVENT: {}",
              printable(error.error)
            )
          }
          Ok(other) => println!("[req {at}] {host} unhandled: {other:?}"),
          Err(error) => {
            summary.errored.insert(relay);
            println!("[req {at}] {host} error: {error:?}");
          }
        }
      }
      Err(error) => {
        summary.group_errors += 1;
        if let GroupOperationError::Timeout { duration } = &error {
          summary.timeout = Some(*duration);
        }
        println!("[req {at}] group error: {error:?}");
      }
    }
  }
  summary.completed = started.elapsed();
  summary
}

/// Formats observations collected while draining a group request.
pub fn format_group_summary(summary: &GroupRequestSummary, members: &[RelayIdentity]) -> String {
  let mut text = format!(
    "[summary] request stream ended at {}\n",
    stamp(summary.completed)
  );
  text.push_str(&match summary.first_eose {
    Some(first) => format!("[summary] first EOSE observed at {}\n", stamp(first)),
    None => "[summary] no EOSE observed\n".into(),
  });
  text.push_str(&format!(
    "[summary] {} deduplicated events; EOSE {}/{}, CLOSED {}/{}, member errors {}/{}\n[summary] {} group errors observed\n",
    summary.events,
    summary.eosed.len(), members.len(),
    summary.closed.len(), members.len(),
    summary.errored.len(), members.len(),
    summary.group_errors,
  ));
  if let Some(duration) = summary.timeout {
    text.push_str(&format!(
      "[summary] group timeout observed, configured deadline {duration:?}\n"
    ));
  }
  for relay in members {
    let events = summary.per_relay.get(relay).copied().unwrap_or(0);
    text.push_str(&format!(
      "[summary]   {} {events} first-seen, EOSE={}, CLOSED={}, error={}\n",
      relay_host(relay),
      summary.eosed.contains(relay),
      summary.closed.contains(relay),
      summary.errored.contains(relay),
    ));
  }
  text
}

/// Formats an elapsed duration as a stable relative timestamp.
pub fn stamp(elapsed: Duration) -> String {
  format!("+{:.2}s", elapsed.as_secs_f64())
}

/// Names a relay identity by host and port, omitting possible path/query tokens.
pub fn relay_host(relay: &RelayIdentity) -> String {
  url_host(relay.as_str())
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
  use super::{printable, relay_host, short_id, url_host};
  use rustic_applesauce::relay::RelayIdentity;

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

  #[test]
  fn relay_host_omits_permission_path_and_query() {
    let relay =
      RelayIdentity::try_new("wss://relay.example:4443/SECRET/feed?token=SECRET").unwrap();
    assert_eq!(relay_host(&relay), "relay.example:4443");
    let relay = RelayIdentity::try_new("ws://[::1]:7777/SECRET?token=SECRET").unwrap();
    assert_eq!(relay_host(&relay), "[::1]:7777");
  }

  #[tokio::test]
  async fn summary_keeps_overlapping_observations_and_other_group_errors() {
    use super::{format_group_summary, print_group_request};
    use rustic_applesauce::relay::{GroupOperationError, RelayTagged, RequestEvent};
    let relay = RelayIdentity::try_new("wss://relay.example/SECRET?token=SECRET").unwrap();
    // Controlled projection input exercises overlap and non-timeout outer errors.
    // A finite single-relay request does not emit CLOSED after its own EOSE.
    let items = futures_util::stream::iter([
      Ok(RelayTagged {
        relay: relay.clone(),
        outcome: Ok(RequestEvent::Eose),
      }),
      Ok(RelayTagged {
        relay: relay.clone(),
        outcome: Ok(RequestEvent::Closed {
          message: "blocked".into(),
        }),
      }),
      Ok(RelayTagged {
        relay: relay.clone(),
        outcome: Err("member failed"),
      }),
      Err(GroupOperationError::Membership("membership failed")),
    ]);
    let summary = print_group_request(items, std::time::Instant::now()).await;
    assert!(summary.first_eose.is_some());
    for observed in [&summary.eosed, &summary.closed, &summary.errored] {
      assert_eq!(observed, &std::collections::BTreeSet::from([relay.clone()]));
    }
    assert_eq!(summary.group_errors, 1);
    assert_eq!(summary.timeout, None);
    let text = format_group_summary(&summary, &[relay]);
    assert!(
      text.contains("EOSE 1/1, CLOSED 1/1, member errors 1/1"),
      "{text}"
    );
    assert!(text.contains("1 group errors observed"), "{text}");
    assert!(
      text.contains("EOSE=true, CLOSED=true, error=true"),
      "{text}"
    );
    assert!(!text.contains("timeout"), "{text}");
    assert!(!text.contains("SECRET"), "{text}");
  }
}
