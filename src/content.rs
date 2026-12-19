//! Read media link metadata from event content.

use url::Url;

const SHA256_HEX_DIGITS: usize = 64;

/// An HTTP(S) link whose path contains a SHA-256 claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaAttachment {
  /// Parsed URL, including its query and fragment.
  pub url: Url,
  /// The last 64-digit hexadecimal match in the URL path, preserving case.
  pub sha256: String,
}

/// Finds hash-addressed HTTP(S) links in content order.
///
/// Scans for lowercase `http://` and `https://`. Whitespace, control
/// characters, semicolons, quotes, brackets, backticks, backslashes,
/// and vertical bars end a link. The URL parser canonicalizes each link.
/// Hashes in the host, query, or fragment are ignored. The results are
/// claims extracted from text.
pub fn media_attachments(content: &str) -> impl Iterator<Item = MediaAttachment> + '_ {
  content
    .split(|ch: char| {
      ch.is_whitespace()
        || ch.is_control()
        || matches!(
          ch,
          '(' | ')' | '[' | ']' | '<' | '>' | '"' | '\'' | '`' | '\\' | '{' | '}' | '|' | ';'
        )
    })
    .filter_map(|token| {
      // A scheme can follow punctuation within the token.
      let candidate = token.match_indices("http").find_map(|(index, _)| {
        let candidate = &token[index..];
        let authority = candidate
          .strip_prefix("https://")
          .or_else(|| candidate.strip_prefix("http://"))?;
        (!authority.starts_with(['/', '?', '#'])).then_some(candidate)
      })?;
      let url = Url::parse(candidate).ok()?;
      let sha256 = url
        .path()
        .rsplit(|ch: char| !ch.is_ascii_hexdigit())
        .find_map(|run| {
          // As with repeated 64-digit matches, skip any partial last match.
          let end = run.len() / SHA256_HEX_DIGITS * SHA256_HEX_DIGITS;
          let start = end.checked_sub(SHA256_HEX_DIGITS)?;
          Some(run[start..end].to_owned())
        })?;
      Some(MediaAttachment { url, sha256 })
    })
}
