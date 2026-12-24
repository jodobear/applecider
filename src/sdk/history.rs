use super::{Client, FetchError, Filter, PooledRelay, ReadError, RelayFetch, TypedRelaySocket};
use crate::client::{BoundedRelayFetch, FetchLimits};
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

/// Work and cursor evidence for one [bounded page](History::next_page_bounded).
#[derive(Debug)]
#[non_exhaustive]
pub struct BoundedHistoryPage<E> {
  /// Admitted candidates and bytes, local stop reason and relay report.
  pub fetch: BoundedRelayFetch<E>,
  /// Only a clean EOSE can advance the cursor.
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
  /// ignore the hint. Use [`History::next_page_bounded`] to limit local work
  /// and independent cursors for independent sources.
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
    let page = self.read_page(timeout, None).await?;
    Ok(page.map(|page| HistoryPage {
      report: page.fetch.report,
      progress: page.progress,
    }))
  }

  /// Like [`Self::next_page`], with inclusive limits for this call alone.
  /// Both candidate limits apply to this one relay. The wire hint stays
  /// unchanged. Any zero limit returns [`PageProgress::Interrupted`] without
  /// taking a read slot or sending a request. A pending page requires a
  /// positive timeout, otherwise this returns [`ReadError::ZeroTimeout`].
  ///
  /// Charge original EVENT object bytes and candidates before verification,
  /// including duplicates and invalid events, as in
  /// [`fetch_bounded_into`](crate::client::fetch_bounded_into). An exact fit
  /// can reach EOSE. On excess or missing length, inspect [`BoundedRelayFetch::stop`].
  /// The refused candidate never reaches the store. Earlier inserts remain
  /// subject to eviction. The socket may buffer and decode more frames.
  ///
  /// Dropping the future or refusing a candidate attempts CLOSE only for
  /// this request and preserves the pending interval. No automatic retry. Budget
  /// the whole traversal, including retries, in the caller.
  pub async fn next_page_bounded(
    &mut self,
    timeout: Duration,
    limits: FetchLimits,
  ) -> Result<Option<BoundedHistoryPage<FetchError<S>>>, ReadError> {
    self.read_page(timeout, Some(limits)).await
  }

  async fn read_page(
    &mut self,
    timeout: Duration,
    limits: Option<FetchLimits>,
  ) -> Result<Option<BoundedHistoryPage<FetchError<S>>>, ReadError> {
    let Some(filter) = &self.pending else {
      return Ok(None);
    };
    let status = self
      .client
      .request_page(self.relay, filter.clone(), timeout, limits)
      .await?;
    let fetch = status.fetch;
    let progress = if !fetch.report.is_clean() {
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
    Ok(Some(BoundedHistoryPage { fetch, progress }))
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
