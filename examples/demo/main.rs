mod demos;

#[tokio::main]
async fn main() {
  // tokio-tungstenite enables rustls without a crypto provider feature, so the
  // process-level default must be installed before any TLS handshake happens.
  #[expect(
    deprecated,
    reason = "rustls 0.23.48 deprecated ring for lacking post-quantum key exchange; \
              choosing a replacement provider is a separate decision"
  )]
  let provider = rustls::crypto::ring::default_provider();
  provider
    .install_default()
    .expect("install rustls ring crypto provider");

  let mut args = std::env::args().skip(1);
  let demo = args.next().unwrap_or_default();
  let options: Vec<String> = args.collect();
  let endpoint = options.iter().find(|arg| !arg.starts_with("--")).cloned();
  let count = options
    .iter()
    .find_map(|arg| arg.strip_prefix("--count="))
    .and_then(|value| value.parse().ok())
    .unwrap_or(5);
  let seconds = options
    .iter()
    .find_map(|arg| arg.strip_prefix("--seconds="))
    .and_then(|value| value.parse().ok());

  match demo.as_str() {
    "relay-websocket" => demos::relay_websocket::run(endpoint, seconds).await,
    "relay-group" => demos::relay_group::run(endpoint, count).await,
    _ => {
      println!("Nostr client stream demo");
      println!();
      println!("usage: cargo run --example demo -- <demo> [url] [options]");
      println!();
      println!(
        "  relay-websocket [url] [--seconds=N]  live reconnecting subscription (default: wss://nos.lol, until Ctrl-C)"
      );
      println!(
        "  relay-group [monitor] [--count=N]  one request across N random NIP-66 relays (default: wss://relay.nostr.watch, 5)"
      );
    }
  }

  tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}
