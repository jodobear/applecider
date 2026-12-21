use super::{Client, FetchError, Filter, PooledRelay, ReadError, RelayFetch, TypedRelaySocket};
use crate::streams::Capacity;
use std::time::Duration;

/// Pagination evidence for one relay. No variant promises complete history.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PageProgress {
  /// The cursor keeps the same interval. Retry only if the caller permits it.
  /// Even after EOSE, a nonzero `invalid`, `unmatched`, `undecodable`, `dropped`
  /// or `future_dated` count in [`HistoryPage::report`] interrupts the page.
  /// Earlier inserts are not rolled back.
  Interrupted,
  /// Clean EOSE with no events. Stop this traversal.
  Empty,
  /// Repeat this oldest second inclusively so ties can arrive.
  Overlap(u64),
  /// No older timestamp on overlap. Record this possible gap and move below it.
  Gap(u64),
}

/// Outcome of a single finite request. Keep gaps separately for each source.
#[derive(Debug)]
pub struct HistoryPage<E> {
  /// Includes rejected frames, refusals and the relay's end reason.
  /// [`RelayFetch::is_timeout`] distinguishes a deadline from other interruptions.
  pub report: RelayFetch<E>,
  /// What happened to the local cursor.
  pub progress: PageProgress,
}

/// A sequential history cursor tied to one client, source and selector.
/// Dropping a pending call leaves the cursor unchanged.
pub struct History<'a, S: TypedRelaySocket> {
  client: &'a Client<S>,
  relay: &'a PooledRelay<S>,
  pending: Option<Filter>,
  overlapping: bool,
}

impl<S: TypedRelaySocket> Client<S>
where
  S::ParentEvent: Sync,
{
  /// Start a local cursor. Each call to [`History::next_page`] requests at
  /// most one page. The smaller of `size` and the filter limit is the wire
  /// hint per page. A zero limit or inverted interval produces no requests.
  /// Set an overall deadline and page budget in the caller. A relay can
  /// ignore the hint. Use independent cursors for independent sources.
  pub fn history<'a>(
    &'a self,
    relay: &'a PooledRelay<S>,
    mut filter: Filter,
    size: Capacity,
  ) -> History<'a, S> {
    let limit = filter.limit.unwrap_or(usize::MAX).min(size.get());
    filter.limit = Some(limit);
    let valid = limit > 0 && filter.since.unwrap_or(0) <= filter.until.unwrap_or(u64::MAX);
    History {
      client: self,
      relay,
      pending: valid.then_some(filter),
      overlapping: false,
    }
  }
}

impl<S: TypedRelaySocket> History<'_, S>
where
  S::ParentEvent: Sync,
{
  /// Next exact wire filter, if this traversal has work left.
  pub fn pending(&self) -> Option<&Filter> {
    self.pending.as_ref()
  }

  /// Request one page. Inspect progress before continuing. `None` means
  /// traversal stopped. Later writes, eviction and arbitrary omissions
  /// can all change the result. Start a new cursor to revisit an interval.
  /// If the driver stops after admission, the page is
  /// [`PageProgress::Interrupted`] with the counts so far.
  pub async fn next_page(
    &mut self,
    timeout: Duration,
  ) -> Result<Option<HistoryPage<FetchError<S>>>, ReadError> {
    let Some(filter) = &self.pending else {
      return Ok(None);
    };
    let status = self
      .client
      .request_page(self.relay, filter.clone(), timeout)
      .await?;
    let report = status.report;
    let progress = if !report.is_complete()
      || report.invalid != 0
      || report.dropped != 0
      || report.future_dated != 0
      || report.unmatched != 0
      || report.undecodable != 0
    {
      PageProgress::Interrupted
    } else {
      let (next, progress) = advance(
        filter.since.unwrap_or(0),
        filter.until,
        self.overlapping,
        status.oldest,
      );
      self.overlapping = matches!(progress, PageProgress::Overlap(_));
      self.pending = next.map(|until| Filter {
        until: Some(until),
        ..filter.clone()
      });
      progress
    };
    Ok(Some(HistoryPage { report, progress }))
  }
}

fn advance(
  since: u64,
  until: Option<u64>,
  overlapping: bool,
  oldest: Option<u64>,
) -> (Option<u64>, PageProgress) {
  match oldest {
    None => (None, PageProgress::Empty),
    Some(t) if overlapping && until == Some(t) => (
      t.checked_sub(1).filter(|older| *older >= since),
      PageProgress::Gap(t),
    ),
    Some(t) => (Some(t), PageProgress::Overlap(t)),
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn omitted_seconds_are_flagged_under_changing_prefix_caps() {
    for mut shape in 0..3_u32.pow(6) {
      let mut rows = Vec::new();
      for time in (0..6).rev() {
        rows.extend(std::iter::repeat_n(time, (shape % 3) as usize));
        shape /= 3;
      }
      for caps in 0..64 {
        let mut until = Some(5);
        let mut overlap = false;
        let mut seen = vec![false; rows.len()];
        let mut gaps = [false; 6];
        for i in 0..13 {
          let Some(end) = until else { break };
          let cap = 1 + ((caps >> (2 * i.min(2))) & 3);
          let mut oldest = None;
          for (j, &time) in rows
            .iter()
            .enumerate()
            .filter(|(_, t)| **t <= end)
            .take(cap)
          {
            seen[j] = true;
            oldest = Some(time);
          }
          let (next, progress) = advance(0, until, overlap, oldest);
          if let PageProgress::Gap(t) = progress {
            gaps[t as usize] = true;
          }
          overlap = matches!(progress, PageProgress::Overlap(_));
          until = next;
        }
        assert!(until.is_none());
        for (i, &time) in rows.iter().enumerate() {
          assert!(seen[i] || gaps[time as usize]);
        }
      }
    }
  }
}
