use applecider::Event;
use applecider::article::Article;
use applecider::content::media_attachments;

fn event(kind: u64, content: &str, tags: &[&[&str]]) -> Event {
  Event {
    id: String::new(),
    pubkey: String::new(),
    created_at: 42,
    kind,
    tags: tags
      .iter()
      .map(|tag| tag.iter().map(|value| (*value).to_owned()).collect())
      .collect(),
    content: content.to_owned(),
    sig: String::new(),
  }
}

#[test]
fn named_tag_values_keep_empty_values_duplicates_and_order() {
  let note = event(
    1,
    "",
    &[
      &[],
      &["t"],
      &["t", ""],
      &["t", "z"],
      &["p", "bob"],
      &["t", "a", "suffix"],
      &["t", "z"],
    ],
  );
  let values = {
    let name = String::from("t");
    note.tag_values(&name).collect::<Vec<_>>()
  };
  assert_eq!(values, ["", "z", "a", "z"]);
  assert_eq!(note.tag_values("p").collect::<Vec<_>>(), ["bob"]);
  assert_eq!(note.tag_values("missing").next(), None);
}

#[test]
fn article_projection_requires_kind_title_and_body() {
  for invalid in [
    event(1, "Body", &[&["title", "Title"]]),
    event(30_023, "", &[&["title", "Title"]]),
    event(30_023, "Body", &[&["title"]]),
    event(30_023, "Body", &[&["title"], &["title", "Later"]]),
  ] {
    assert!(Article::parse(&invalid).is_none());
  }
  let draft = event(30_023, "Body", &[&["title", ""], &["title", "Later"]]);
  let article = Article::parse(&draft).unwrap();
  assert_eq!(article.title(), "");
  assert_eq!(article.published_at(), 42);
}

#[test]
fn article_uses_explicit_unsigned_seconds_or_falls_back() {
  for (tag, expected) in [
    ("123", 123),
    ("+123", 123),
    ("0", 0),
    ("", 42),
    ("-1", 42),
    ("0x10", 42),
    ("99later", 42),
    ("18446744073709551616", 42),
  ] {
    let draft = event(
      30_023,
      "Body",
      &[&["title", "Title"], &["published_at", tag]],
    );
    assert_eq!(
      Article::parse(&draft).unwrap().published_at(),
      expected,
      "{tag:?}"
    );
  }
}

#[test]
fn media_attachment_urls_keep_order_and_last_path_hash() {
  let first = "aB".repeat(32);
  let last = "09".repeat(32);
  let text = format!(
    "({first}) [image](https://EXAMPLE.org:443/{first}/{last}.png?size=2#view)\nhttp://localhost/{first}{last}aa"
  );
  let attachments = media_attachments(&text).collect::<Vec<_>>();
  assert_eq!(attachments.len(), 2);
  assert_eq!(
    attachments[0].url.as_str(),
    format!("https://example.org/{first}/{last}.png?size=2#view")
  );
  assert_eq!(attachments[0].sha256, last);
  assert_eq!(attachments[1].sha256, last);
}

#[test]
fn media_attachment_urls_require_a_valid_http_url_and_path_hash() {
  let hash = "ca".repeat(32);
  let invalid = format!(
    "https://example.org/bare?q={hash} https://example.org/#/{hash} https://{hash}.org/ \
     https://example.org:65536/{hash} ftp://example.org/{hash} \
     https://example.org/{}.jpg https://example.org/{hash}/../other",
    &hash[..63]
  );
  assert_eq!(media_attachments(&invalid).count(), 0);
}

#[test]
fn media_attachment_urls_split_at_semicolons() {
  let first_hash = "ab".repeat(32);
  let second_hash = "cd".repeat(32);
  let first = format!("https://a.example/{first_hash}.png");
  let second = format!("https://b.example/{second_hash}.jpg");
  let text = format!("{first};{second}; then prose");
  let attachments = media_attachments(&text).collect::<Vec<_>>();
  let actual = attachments
    .iter()
    .map(|entry| (entry.url.as_str(), entry.sha256.as_str()))
    .collect::<Vec<_>>();
  assert_eq!(
    actual,
    [
      (first.as_str(), first_hash.as_str()),
      (second.as_str(), second_hash.as_str()),
    ]
  );
}
