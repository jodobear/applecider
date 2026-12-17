//! Validated WebSocket relay identities with pathname slash normalization.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use url::{Host, Url};

/// An immutable canonical identity for a single WebSocket relay.
///
/// The value is intentionally narrower than a generic URL normalizer. It
/// folds scheme/host case, default ports, empty roots, literal dot segments,
/// and repeated pathname slashes. `/feed` and `//feed` share an identity,
/// matching Applesauce's slash-normalization policy. Encoded path bytes and
/// query bytes remain identity-bearing; `/feed/` remains distinct from `/feed`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelayIdentity(String);

/// Why a relay identity could not be constructed without performing I/O.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayIdentityError {
  /// The supplied text is not an absolute URL accepted by `url`.
  InvalidUrl(String),
  /// The URL scheme is not `ws` or `wss`.
  UnsupportedScheme(String),
  /// The URL does not name a relay host.
  MissingHost,
  /// The URL embeds a username or password.
  Credentials,
  /// The URL includes a fragment, which is not sent to a relay.
  Fragment,
}

impl fmt::Display for RelayIdentityError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidUrl(error) => write!(f, "invalid relay URL: {error}"),
      Self::UnsupportedScheme(scheme) => write!(f, "unsupported relay URL scheme: {scheme}"),
      Self::MissingHost => f.write_str("relay URL must include a host"),
      Self::Credentials => f.write_str("relay URL must not include credentials"),
      Self::Fragment => f.write_str("relay URL must not include a fragment"),
    }
  }
}

impl std::error::Error for RelayIdentityError {}

impl RelayIdentity {
  /// Parses and selectively canonicalizes a WebSocket relay URL.
  ///
  /// Returns [`RelayIdentityError::InvalidUrl`] if the input contains a
  /// control character, whitespace or a Unicode bidi control anywhere, even
  /// where URL parsing would strip or encode it. The identity keeps raw path
  /// and query text, so these would otherwise reach keys, logs and output.
  /// Percent-encoded forms such as `%1B` and `%20` stay valid and unchanged.
  pub fn try_new(input: impl AsRef<str>) -> Result<Self, RelayIdentityError> {
    let input = input.as_ref();
    if input.chars().any(is_hidden_or_reordering) {
      return Err(RelayIdentityError::InvalidUrl(
        "relay URL must not contain control, whitespace or bidi control characters".into(),
      ));
    }
    if input
      .split_once("://")
      .is_some_and(|(_, authority_and_suffix)| {
        authority_and_suffix.starts_with(['/', '?', '#']) || authority_and_suffix.is_empty()
      })
    {
      return Err(RelayIdentityError::MissingHost);
    }
    let parsed = match Url::parse(input) {
      Ok(parsed) => parsed,
      Err(url::ParseError::EmptyHost) => return Err(RelayIdentityError::MissingHost),
      Err(error) => return Err(RelayIdentityError::InvalidUrl(error.to_string())),
    };
    let scheme = parsed.scheme().to_ascii_lowercase();
    if scheme != "ws" && scheme != "wss" {
      return Err(RelayIdentityError::UnsupportedScheme(scheme));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
      return Err(RelayIdentityError::Credentials);
    }
    if parsed.fragment().is_some() {
      return Err(RelayIdentityError::Fragment);
    }
    let host = match parsed.host() {
      Some(Host::Domain(host)) => host.to_ascii_lowercase(),
      Some(Host::Ipv4(host)) => host.to_string(),
      Some(Host::Ipv6(host)) => format!("[{host}]"),
      None => return Err(RelayIdentityError::MissingHost),
    };
    let port = parsed.port().filter(|port| match scheme.as_str() {
      "ws" => *port != 80,
      "wss" => *port != 443,
      _ => true,
    });
    let (path, query) = raw_path_and_query(input)?;
    let mut canonical = format!("{scheme}://{host}");
    if let Some(port) = port {
      canonical.push(':');
      canonical.push_str(&port.to_string());
    }
    canonical.push_str(&normalize_path(path));
    if let Some(query) = query {
      canonical.push('?');
      canonical.push_str(query);
    }
    Ok(Self(canonical))
  }

  /// Returns the canonical WebSocket URL used for equality and hashing.
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

/// Characters that are invisible or can reorder surrounding text: controls,
/// whitespace and the Unicode Bidi_Control set.
fn is_hidden_or_reordering(c: char) -> bool {
  c.is_control()
    || c.is_whitespace()
    || matches!(
      c,
      '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
    )
}

fn raw_path_and_query(input: &str) -> Result<(&str, Option<&str>), RelayIdentityError> {
  let scheme_end = input
    .find("://")
    .ok_or_else(|| RelayIdentityError::InvalidUrl("missing authority separator".into()))?;
  let after_authority = &input[scheme_end + 3..];
  let suffix_start = after_authority
    .char_indices()
    .find_map(|(index, character)| matches!(character, '/' | '?' | '#').then_some(index))
    .unwrap_or(after_authority.len());
  let suffix = &after_authority[suffix_start..];
  let (path, query) = match suffix.split_once('?') {
    Some((path, query)) => (path, Some(query)),
    None => (suffix, None),
  };
  Ok((path, query))
}

fn normalize_path(raw_path: &str) -> String {
  if raw_path.is_empty() || raw_path == "/" {
    return "/".into();
  }

  let mut segments = Vec::new();
  for segment in raw_path.split('/').skip(1) {
    match segment {
      "." => {}
      ".." => {
        segments.pop();
      }
      segment => segments.push(segment),
    }
  }
  // Resolve dots first so `..` removes the original previous segment.
  segments.retain(|segment| !segment.is_empty());
  let mut normalized = String::from("/");
  normalized.push_str(&segments.join("/"));
  if raw_path.ends_with('/') && !normalized.ends_with('/') {
    normalized.push('/');
  }
  normalized
}

impl fmt::Display for RelayIdentity {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl FromStr for RelayIdentity {
  type Err = RelayIdentityError;

  fn from_str(input: &str) -> Result<Self, Self::Err> {
    Self::try_new(input)
  }
}

impl TryFrom<&str> for RelayIdentity {
  type Error = RelayIdentityError;

  fn try_from(input: &str) -> Result<Self, Self::Error> {
    Self::try_new(input)
  }
}

impl Serialize for RelayIdentity {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(self.as_str())
  }
}

impl<'de> Deserialize<'de> for RelayIdentity {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    let value = String::deserialize(deserializer)?;
    Self::try_new(value).map_err(serde::de::Error::custom)
  }
}

#[cfg(test)]
mod tests {
  use super::{RelayIdentity, RelayIdentityError};

  #[test]
  fn canonicalization_contract_table() {
    let equivalent = [
      "WSS://Relay.EXAMPLE",
      "wss://relay.example/",
      "wss://relay.example:443/",
      "wss://relay.example/a/./b/../c",
    ];
    let identity = RelayIdentity::try_new(equivalent[0]).unwrap();
    assert_eq!(identity.to_string(), "wss://relay.example/");
    for input in &equivalent[1..3] {
      assert_eq!(RelayIdentity::try_new(input).unwrap(), identity);
    }
    assert_eq!(
      RelayIdentity::try_new(equivalent[3]).unwrap().to_string(),
      "wss://relay.example/a/c"
    );

    let distinct = [
      "ws://relay.example/",
      "wss://relay.example/path",
      "wss://relay.example/Path",
      "wss://relay.example/%70ath",
      "wss://relay.example/?a=1&b=2",
      "wss://relay.example/?b=2&a=1",
      "wss://relay.example/?a=1&a=2",
    ];
    let root = RelayIdentity::try_new("wss://relay.example/").unwrap();
    for input in distinct {
      assert_ne!(RelayIdentity::try_new(input).unwrap(), root, "{input}");
    }

    let serialized = serde_json::to_string(&identity).unwrap();
    assert_eq!(serialized, "\"wss://relay.example/\"");
    assert_eq!(
      serde_json::from_str::<RelayIdentity>(&serialized).unwrap(),
      identity
    );
  }

  #[test]
  fn relay_identity_collapses_repeated_path_slashes() {
    for (suffix, expected_suffix) in [
      ("//feed", "/feed"),
      ("///feed/", "/feed/"),
      ("/a//feed", "/a/feed"),
      ("///", "/"),
      ("//feed?x=1&x=2&next=//a", "/feed?x=1&x=2&next=//a"),
      ("//a%2F%2Fb", "/a%2F%2Fb"),
    ] {
      let identity = RelayIdentity::try_new(format!("wss://relay.example{suffix}")).unwrap();
      let expected_url = format!("wss://relay.example{expected_suffix}");
      assert_eq!(identity.as_str(), expected_url);
      assert_eq!(identity, RelayIdentity::try_new(&expected_url).unwrap());
      let serialized = serde_json::to_string(&identity).unwrap();
      assert_eq!(
        serde_json::from_str::<RelayIdentity>(&serialized).unwrap(),
        identity
      );
    }
  }

  #[test]
  fn literal_dot_segments_resolve_before_slashes_collapse() {
    for (path, expected) in [("//a/./b/../feed", "/a/feed"), ("/a//../feed", "/a/feed")] {
      let identity = RelayIdentity::try_new(format!("wss://relay.example{path}")).unwrap();
      assert_eq!(identity.as_str(), format!("wss://relay.example{expected}"));
    }
  }

  #[test]
  fn encoded_dot_segments_are_preserved() {
    let identity = RelayIdentity::try_new("wss://relay.example//%2e/%2F").unwrap();
    assert_eq!(identity.as_str(), "wss://relay.example/%2e/%2F");
  }

  #[test]
  fn invalid_identity_contract_table() {
    assert!(matches!(
      RelayIdentity::try_new("relay.example"),
      Err(RelayIdentityError::InvalidUrl(_))
    ));
    assert!(matches!(
      RelayIdentity::try_new("https://relay.example"),
      Err(RelayIdentityError::UnsupportedScheme(_))
    ));
    assert!(matches!(
      RelayIdentity::try_new("wss:///path"),
      Err(RelayIdentityError::MissingHost)
    ));
    assert!(matches!(
      RelayIdentity::try_new("wss://user:pass@relay.example"),
      Err(RelayIdentityError::Credentials)
    ));
    assert!(matches!(
      RelayIdentity::try_new("wss://relay.example/#fragment"),
      Err(RelayIdentityError::Fragment)
    ));
  }

  #[test]
  fn controls_whitespace_and_bidi_controls_are_rejected_anywhere() {
    for input in [
      "wss://relay.example/a\u{1b}[31m",
      "wss://relay.example/?t=\r",
      "wss://rel\nay.example",
      "wss://relay.example/\tfeed",
      "wss://relay.example/\u{7f}",
      "wss://relay.example/\u{9b}31m",
      "wss://relay.example/a b",
      "wss://relay.example/?q=a b",
      "wss://relay.example/\u{a0}",
      " wss://relay.example",
      "wss://relay.example\n",
      "wss://relay.example/\u{202e}x",
      "wss://relay.example/?t=\u{2066}",
      "wss://relay.example/\u{200e}",
    ] {
      let error = RelayIdentity::try_new(input).unwrap_err();
      assert!(
        matches!(&error, RelayIdentityError::InvalidUrl(_)),
        "{input:?}: {error:?}"
      );
      assert!(!error.to_string().contains("example"), "{error}");
    }
    // Encoded forms and readable Unicode stay valid and byte-identical.
    for input in [
      "wss://relay.example/%1B?t=%E2%80%AE%20x",
      "wss://relay.example/%20",
      "wss://relay.example/café?q=日本",
    ] {
      assert_eq!(RelayIdentity::try_new(input).unwrap().as_str(), input);
    }
  }
}
