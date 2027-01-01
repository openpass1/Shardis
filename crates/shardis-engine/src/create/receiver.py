"""Independent libtorrent receiver. Its only source of addresses is the torrent."""

import errno
from hashlib import sha256
from pathlib import Path
import re
import sys
import time

import libtorrent as lt


LOCAL = "127.0.0.1"


def session():
    alerts = lt.alert.category_t
    client = lt.session(
        {
            "listen_interfaces": f"{LOCAL}:0",
            "outgoing_interfaces": LOCAL,
            "dht_bootstrap_nodes": "",
            "enable_dht": False,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "enable_incoming_utp": False,
            "enable_outgoing_utp": False,
            "close_redundant_connections": False,
            "in_enc_policy": 2,
            "out_enc_policy": 2,
            "apply_ip_filter_to_trackers": True,
            "alert_mask": (
                alerts.storage_notification
                | alerts.tracker_notification
                | alerts.connect_notification
                | alerts.peer_notification
            ),
        }
    )
    allowed = lt.ip_filter()
    allowed.add_rule("0.0.0.0", "255.255.255.255", 1)
    allowed.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
    allowed.add_rule(LOCAL, LOCAL, 0)
    client.set_ip_filter(allowed)
    deadline = time.monotonic() + 5
    while not client.listen_port():
        if time.monotonic() >= deadline:
            raise TimeoutError("no loopback listener")
        time.sleep(0.01)
    return client


def check_v2(raw):
    """Independent 16 KiB leaves and a partially populated final subtree."""
    def node(data):
        return sha256(data).digest()

    def leaf(length, root):
        return {b"": {b"length": length, b"pieces root": root}}

    block = 16384
    a, b, c, d = (node(bytes([value]) * block) for value in range(4))
    first = node(a + b)
    second = node(c + d)
    third = node(node(b"end") + bytes(32))
    root = node(node(first + second) + node(third + node(bytes(64))))
    info = {
        b"file tree": {
            b"a": leaf(3, node(b"abc")),
            b"dir": {b"tail": leaf(4 * block + 3, root)},
        },
        b"meta version": 2,
        b"name": b"bundle",
        b"piece length": 2 * block,
    }
    expected = {b"info": info, b"piece layers": {root: first + second + third}}
    if raw != lt.bencode(expected):
        raise ValueError("unexpected BEP 52 file tree or piece layers")
    torrent = lt.load_torrent_buffer(raw).ti
    if torrent.piece_length() != 2 * block or torrent.name() != "bundle":
        raise ValueError("libtorrent did not recognize the v2 layout")


def receive(case):
    if lt.__version__.split(".")[:3] != ["2", "1", "3"]:
        raise RuntimeError("expected libtorrent 2.1.3")
    raw = Path("created.torrent").read_bytes()
    if case == "verify-v2":
        check_v2(raw)
        return
    params = lt.load_torrent_buffer(raw)
    if (
        len(params.trackers) != 1
        or not re.fullmatch(r"http://127\.0\.0\.1:[1-9][0-9]{0,4}/announce", params.trackers[0])
        or params.peers
        or params.dht_nodes
        or params.url_seeds
        or getattr(params, "http_seeds", [])
    ):
        raise ValueError("unexpected discovery source")
    flags = lt.torrent_flags
    params.save_path = str(Path.cwd())
    params.flags &= ~(flags.auto_managed | flags.paused)
    params.flags |= (
        flags.disable_dht | flags.disable_lsd | flags.disable_pex | flags.apply_ip_filter
    )
    client = session()
    handle = client.add_torrent(params)
    discovered = False
    flushing = False
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        status = handle.status()
        if status.errc.value():
            raise RuntimeError("receiver storage failure")
        if case != "download" and (status.total_payload_download or status.is_seeding):
            raise RuntimeError("unexpected transfer with an unreachable endpoint")
        for alert in client.pop_alerts():
            if isinstance(alert, lt.tracker_reply_alert) and alert.num_peers == 1:
                discovered = True
            if case == "tracker-down" and isinstance(alert, lt.tracker_error_alert):
                if not discovered and alert.error.value() == errno.ECONNREFUSED:
                    return
            if case == "port-closed" and isinstance(alert, lt.peer_disconnected_alert):
                if discovered and alert.error.value() == errno.ECONNREFUSED:
                    return
            if flushing and isinstance(alert, lt.cache_flushed_alert) and alert.handle == handle:
                client.pause()
                return
        if status.is_seeding and discovered and not flushing:
            handle.flush_cache()
            flushing = True
        time.sleep(0.01)
    raise TimeoutError(f"missing libtorrent result for {case}, {discovered=}, {flushing=}")


if __name__ == "__main__":
    receive(sys.argv[1])
