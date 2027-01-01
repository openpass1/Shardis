//! Experimental BitTorrent v1 and v2 engine. Keep peer I/O separate from the
//! deterministic model so cancellation and disk completion can be reordered
//! freely in tests.

pub mod bencode;
pub mod create;
pub mod dht;
pub mod magnet;
pub mod metadata;
pub mod metainfo;
pub mod network;
pub mod pex;
pub mod picker;
pub mod pieces;
pub mod storage;
pub mod tracker;
pub mod wire;

// Keep the legacy peer ID exactly eight bytes. The extension handshake
// carries the full Cargo version even when a component has multiple digits.
const fn digit(value: &str) -> u8 {
    if value.len() == 1 {
        value.as_bytes()[0]
    } else {
        b'9'
    }
}

pub(crate) const PEER_PREFIX: &[u8; 8] = &[
    b'-',
    b'S',
    b'H',
    digit(env!("CARGO_PKG_VERSION_MAJOR")),
    digit(env!("CARGO_PKG_VERSION_MINOR")),
    digit(env!("CARGO_PKG_VERSION_PATCH")),
    b'0',
    b'-',
];

pub(crate) fn identify(hello: &mut String) {
    const NAME: &str = concat!("Shardis ", env!("CARGO_PKG_VERSION"));
    hello.push_str(&format!("1:v{}:{NAME}", NAME.len()));
}

#[test]
fn handshake_identifies_this_build() {
    let mut hello = String::new();
    identify(&mut hello);
    let version = format!("Shardis {}", env!("CARGO_PKG_VERSION"));
    assert_eq!(hello, format!("1:v{}:{version}", version.len()));
    assert_eq!(&PEER_PREFIX[..3], b"-SH");
    assert!(PEER_PREFIX[3..7].iter().all(u8::is_ascii_digit));
}
