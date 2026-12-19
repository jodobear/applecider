use applecider::article::Article;
use applecider::content::media_attachments;
use serde_json::{Value, json};

pub(super) fn observe(id: &str) -> Value {
  match id {
    "article-tags" => {
      let mut event = super::raw("LOW_42");
      event.kind = 30_023;
      event.content = "Body".into();
      event.tags = vec![vec!["title".into(), "Title".into()]];
      let article = Article::parse(&event);
      json!({
        "title": article.as_ref().map(Article::title),
        "published": article.as_ref().map(Article::published_at),
        "valid": article.is_some(),
      })
    }
    "content-media" => {
      let text = format!("image https://example.org/{}.png", "ab".repeat(32));
      json!(
        media_attachments(&text)
          .map(|media| json!({"url": media.url.as_str(), "sha256": media.sha256}))
          .collect::<Vec<_>>()
      )
    }
    "tag-pipeline" => {
      let mut event = super::raw("LOW_42");
      event.tags = vec![
        vec!["t".into()],
        vec!["t".into(), "".into()],
        vec!["t".into(), "cat".into()],
        vec!["p".into(), "bob".into()],
      ];
      json!(event.tag_values("t").collect::<Vec<_>>())
    }
    _ => unreachable!("Unknown content behavior case {id}"),
  }
}
