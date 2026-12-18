mod demos;

#[tokio::main]
async fn main() -> std::process::ExitCode {
  // Select explicitly so dependency feature unification cannot make the
  // process-level provider ambiguous before the first TLS handshake.
  rustls::crypto::aws_lc_rs::default_provider()
    .install_default()
    .expect("install rustls aws-lc-rs crypto provider");

  let mut args = std::env::args().skip(1);
  let demo = args.next().unwrap_or_default();
  let options: Vec<String> = args.collect();
  let endpoint = options.iter().find(|arg| !arg.starts_with("--")).cloned();
  let seconds = options
    .iter()
    .find_map(|arg| arg.strip_prefix("--seconds="))
    .and_then(|value| value.parse().ok());

  match demo.as_str() {
    "relay-websocket" => demos::relay_websocket::run(endpoint, seconds).await,
    "relay-group" => match demos::relay_group::Options::parse(&options) {
      Ok(options) => demos::relay_group::run(options).await,
      Err(error) => {
        eprintln!("[demo] {error}");
        return std::process::ExitCode::FAILURE;
      }
    },
    _ => {
      println!("Nostr client stream demo");
      println!();
      println!("usage: cargo run --example demo -- <demo> [url] [options]");
      println!();
      println!(
        "  relay-websocket [url] [--seconds=N]  live reconnecting subscription (default: wss://nos.lol, until Ctrl-C)"
      );
      println!(
        "  relay-group [monitor] [--count=N] [--allow-relay=URL]...  request up to N verified, explicitly permitted NIP-66 relays (default monitor: wss://relay.nostr.watch, count: 5, permissions: none)"
      );
    }
  }

  tokio::time::sleep(std::time::Duration::from_millis(300)).await;
  std::process::ExitCode::SUCCESS
}
