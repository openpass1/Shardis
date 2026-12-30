#!/usr/bin/env bash
# Called unprivileged with only loopback, after fetching dependencies.
set -euo pipefail
client=$1
lab=$2
out=$3
export CARGO_TARGET_DIR="$HOME/build"
export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
export SUPERSEEDR_PEER_TRANSPORT=tcp
export CARGO_BUILD_JOBS=3 RUST_BACKTRACE=0
args=(--frozen --release)
binary="$CARGO_TARGET_DIR/release/examples/shardis_probe"
case "$client" in
  shardis) crate=crates/shardis-engine; package=shardis-engine; source=shardis ;;
  vortex) crate=bittorrent; package=vortex-bittorrent; source=vortex ;;
  rqbit|bt) crate=crates/librqbit; package=librqbit; source=rqbit ;;
  mtorrent) package=mtorrent-cli; binary="$CARGO_TARGET_DIR/release/mtorrent-cli" ;;
  superseedr) package=superseedr; binary="$CARGO_TARGET_DIR/release/superseedr"
    args+=(--no-default-features --features synthetic-load) ;;
  imdl) package=imdl; binary="$CARGO_TARGET_DIR/release/imdl" ;;
  *) exit 2 ;;
esac
if [[ -n ${crate:-} ]]; then
  mkdir -p "$crate/examples"
  test ! -e "$crate/examples/shardis_probe.rs"
  cp "$lab/$source.rs" "$crate/examples/shardis_probe.rs"
  flags=()
  if [[ "$client" == bt ]]; then
    flags+=(--cfg bolt)
  fi
  cargo rustc -q "${args[@]}" -p "$package" --example shardis_probe -- \
    --check-cfg 'cfg(bolt)' "${flags[@]}"
else
  cargo build -q "${args[@]}" -p "$package" --bin "$package"
fi

if [[ "$client" == shardis ]]; then
  python3 -B -W error -m unittest discover -s "$lab" -v
fi
status=0
python3 -B "$lab/probe.py" "$client" "$binary" "$out/results.jsonl" || status=1

# Test names are pinned to the specified revisions. A zero-test run is an error.
suite() {
  local name=$1
  shift
  cargo test "${args[@]}" "$@" --test-threads=1 2>&1 | tee "$out/$name.log"
  grep -Eq 'test result: ok\. [1-9][0-9]* passed' "$out/$name.log"
}
case "$client" in
  vortex)
    suite peers -p "$package" --lib -- buf_pool::tests:: peer_comm::tests::slow_start \
      peer_comm::tests::desired_queue_size peer_comm::tests::extension_handshake_with_reqq \
      peer_comm::tests::snubbed_peer peer_comm::tests::endgame_mode \
      peer_comm::tests::request_timeout_ peer_comm::tests::request_message_queues_disk_reads ;;
  mtorrent)
    suite peers -p mtorrent --lib -- core::peer::tests:: core::ctrl::tests:: \
      core::verifier::tests:: core::selection::tests:: core::connections::tests:: ;;
  superseedr)
    suite scheduler -p "$package" --lib -- test_dynamic_window_ integrity_scheduler::tests:: \
      test_piece_verified_invalid_disconnects_peer test_assign_work_multi_piece_saturation
    suite recovery -p "$package" --lib -- --ignored --nocapture stall_reproduction_ synthetic_window_recovery_ ;;
  bt)
    suite creator -p "$package" --lib -- private_flag_trackers_and_exact_piece_boundary \
      a_file_that_changes_meanwhile_makes_no_torrent v2_and_hybrid_match_libtorrent_byte_for_byte
    suite cache -p "$package" --lib -- several_peers_asking_for_one_block_cost_one_read \
      without_a_budget_every_request_reads_the_disk_as_before a_piece_taken_back_is_not_served_from_memory \
      a_piece_that_changes_while_it_is_read_is_sent_fresh_and_not_kept \
      pausing_drops_what_the_torrent_kept a_new_file_selection_drops_what_the_torrent_kept \
      waiting_requests_are_read_together_and_cancelled_ones_are_not \
      a_damaged_piece_is_neither_sent_nor_kept each_mode_saves_reads_and_never_reads_more_than_a_little_in_vain \
      a_swarm_with_the_read_cache_gets_every_byte_right ;;
esac
exit "$status"
