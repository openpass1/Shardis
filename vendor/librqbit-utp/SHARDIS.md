# Shardis copy of librqbit-utp 0.7.0

This directory contains the library and unit tests from the
[crates.io release](https://crates.io/crates/librqbit-utp/0.7.0).
The release identifies [upstream commit c26f57b2debbe35ed0ace1ad419de529f7a5bf95](https://github.com/ikatson/librqbit-utp/tree/c26f57b2debbe35ed0ace1ad419de529f7a5bf95).
The SHA-256 of the original `librqbit-utp-0.7.0.crate` archive is
`4f3bfdc73944bc76cab24d5690a98816770040a654c449edf5ff2b9ba22626aa`.

`NOTICE` preserves the upstream copyright and license notice verbatim.
`LICENSE` contains the complete Apache License 2.0. Modified files carry a
Shardis comment. Only `shardis-engine` selects this copy by path.

## Changes

- Apply Clippy's equivalent let chains and nonzero division to the socket,
  stream and drop guard code.
- `src/socket.rs` and `src/stream_dispatch.rs` limit each incoming stream
  queue to 128 datagrams. A full queue drops the new packet without waiting.
  A closed receiver removes the stream. The control channel is unchanged.
- The dispatcher still receives into 16 KiB. It discards datagrams over
  2048 bytes before parsing, including truncated reads and Winsock
  `WSAEMSGSIZE`. This permits the default link MTU of 1500 bytes.
- An outgoing connection accepts a SYN-ACK only when the remote address,
  acknowledgment number and connection ID match the pending SYN.
- Check the per-address limit before sending an outgoing SYN. Retry it once
  after one second within the caller's deadline, with the original identifiers
  and a fresh timestamp in microseconds. The dispatcher checks policy and
  pending ownership again. Skip the ambiguous RTT sample after a retry
  (Karn's algorithm). Only inbound handshakes arm the initial idle timer.
- A private socket reserves separate incoming and outgoing slots via
  `SocketOpts::outgoing_slots`. Pending dials count against the outbound
  quota. Both directions still share the total stream limit.
- `SocketOpts::accept_from` defaults to `None`. When set on a listener, the
  dispatcher checks every datagram's source before parsing or routing it.
  Each listener can consult a different set of tracker-approved endpoints.
  Queued SYNs, control replies and payload sends recheck this policy.
  Rejected addresses receive no response. A receive-side connection reset
  from a closed UDP port leaves the shared listener running. A send failure
  still fails the affected stream. Outgoing sockets keep their error handling.
- A filtered listener queues at most one SYN per remote address and
  connection ID, up to 32 entries and the number of free stream slots.
  Overflow is silent. The listener sends one SYN-ACK on acceptance. Until
  a DATA or STATE packet acknowledges the expected sequence number, it
  suppresses retransmissions, payload and close replies. Timeout or dropping
  both stream halves releases an unconfirmed stream. Confirmed connections
  retain the usual data retransmission budget.
- The optional `per-connection-metrics` code uses the data packet's header
  and payload lengths in place of an undefined variable in the release.
  Shardis leaves this feature off.
- `Cargo.toml` is based on the published `Cargo.toml.orig`. Examples,
  external interoperability tests in `src/e2e_tests` and their dependencies
  are omitted. Unit tests use the bounded queue and drain long input batches.
  The CUBIC test checks the same absolute tolerance directly. Test helpers
  leave the process environment and logging configuration alone.

## Verification

Run the Shardis loopback tests from the workspace root with
`cargo test --locked -p shardis-engine --test utp`. The library is excluded
from the workspace. Its standalone lockfile pins the same registry versions
and checksums as the root lockfile when this copy was imported. Linux CI
runs its unit tests separately.

```sh
cargo test --locked --manifest-path vendor/librqbit-utp/Cargo.toml --target-dir target --lib
```

The tests in `src/socket/shardis_tests.rs` cover overflow, closed receivers,
datagram boundaries, lost outbound SYNs, cancellation, per-address limits,
invalid SYN-ACKs, source filtering and isolated socket
errors. The tests in `src/stream_dispatch/tests/listener.rs` use a virtual
clock to check pre-confirmation behavior and normal data retransmissions.
