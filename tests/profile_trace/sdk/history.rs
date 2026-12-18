use super::*;
use applecider::sdk::PageProgress;
use serde_json::json;

const TIMEOUT: Duration = Duration::from_secs(3);

// Seven notes signed with published test key 1. Three compete at second 100.
fn notes() -> Vec<Event> {
  let mut events: Vec<Event> = serde_json::from_str(include_str!("history.json")).unwrap();
  events.sort_by(applecider::compare_events_newest_first);
  events
}

fn interval() -> Filter {
  Filter {
    since: Some(98),
    until: Some(105),
    kinds: Some(vec![1]),
    authors: Some(vec![notes()[0].pubkey.clone()]),
    ..Filter::default()
  }
}

#[tokio::test(start_paused = true)]
async fn reduced_cap_flags_a_gap_and_still_reaches_older_notes() {
  for first in [2, 5] {
    bounded_trace(async {
      let rows = notes();
      let (pool, mut remote) = relays(&[R1]);
      let r = &mut remote[0];
      let size = Capacity::new(7).unwrap();
      let (client, driver) = Client::open(EventStore::new(), size, || NOW);
      let task = tokio::spawn(driver);
      let mut pages = client.history(&pool[0], interval(), size);
      let mut gaps = Vec::new();
      for i in 0..10 {
        let Some(next) = pages.pending().cloned() else {
          break;
        };
        let (result, ()) = tokio::join!(pages.next_page(TIMEOUT), async {
          let filters = r.accept().await;
          assert_eq!(json!(filters), json!([next]));
          let expected = Filter {
            until: next.until,
            limit: Some(7),
            ..interval()
          };
          assert_eq!(json!(next), json!(expected));
          for row in
            rows
              .iter()
              .filter(|row| next.matches(row))
              .take(if i == 0 { first } else { 2 })
          {
            r.send(row.clone());
          }
          r.eose();
        });
        let page = result.unwrap().unwrap();
        assert!(page.report.is_complete());
        if let PageProgress::Gap(second) = page.progress {
          gaps.push(second);
        }
      }
      assert!(pages.next_page(TIMEOUT).await.unwrap().is_none());
      assert!(gaps.contains(&100));
      let feed = client.timeline(&interval(), size).await.unwrap();
      assert_eq!(feed.events.len(), 6);
      assert_eq!(feed.events.last().unwrap().as_event().created_at, 99);
      client.shutdown();
      task.await.unwrap();
    })
    .await;
  }
}

#[tokio::test(start_paused = true)]
async fn timeout_forgery_and_cancellation_preserve_the_request() {
  bounded_trace(async {
    let (pool, mut remote) = relays(&[R1]);
    let r = &mut remote[0];
    let size = Capacity::new(2).unwrap();
    let (client, driver) = Client::open(EventStore::new(), size, || NOW);
    let task = tokio::spawn(driver);
    let mut pages = client.history(&pool[0], interval(), size);
    let original = pages.pending().unwrap().clone();
    tokio::select! {
      _ = pages.next_page(TIMEOUT) => panic!("premature reply"),
      _ = r.accept() => {}
    }
    for timeout in [true, false] {
      let (result, ()) = tokio::join!(pages.next_page(TIMEOUT), async {
        assert_eq!(json!(r.accept().await), json!([original]));
        let mut note = notes()[0].clone();
        r.send(note.clone());
        if !timeout {
          note.content.clear();
          r.send(note);
          r.eose();
        }
      });
      let page = result.unwrap().unwrap();
      assert_eq!(page.progress, PageProgress::Interrupted);
      assert_eq!(page.report.accepted, 1);
      assert_eq!(page.report.invalid, usize::from(!timeout));
      assert_eq!(json!(pages.pending()), json!(original));
    }
    client.shutdown();
    assert_eq!(task.await.unwrap().len(), 1);
  })
  .await
}
