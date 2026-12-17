//! Offline comparisons of benchmark-only alternatives. See docs/TESTING.md.

use rustic_applesauce::event;

mod fanout;
mod filters;
#[allow(dead_code)]
#[path = "../../src/fixtures.rs"]
mod fixtures;

const RUNS: usize = 9;

// Rotate the first method so the baseline does not always get a cold start.
fn compare<T: Copy, const N: usize>(
  case: &str,
  methods: [(&str, T); N],
  mut measure: impl FnMut(T, usize) -> f64,
) {
  let mut samples = [[0.0; N]; RUNS];
  for (pass, row) in samples.iter_mut().enumerate() {
    for offset in 0..N {
      let index = (pass + offset) % N;
      row[index] = measure(methods[index].1, pass);
    }
  }
  for (index, (method, _)) in methods.iter().enumerate() {
    let mut times = samples.map(|row| row[index]);
    let wins = samples.iter().filter(|row| row[index] < row[0]).count();
    times.sort_unstable_by(f64::total_cmp);
    let median = times[RUNS / 2];
    let low = times[0];
    let high = times[RUNS - 1];
    print!("{case} {method} {median:.3} µs ({low:.3} to {high:.3})");
    if index > 0 {
      print!(" faster in {wins}/{RUNS}");
    }
    println!();
  }
}
