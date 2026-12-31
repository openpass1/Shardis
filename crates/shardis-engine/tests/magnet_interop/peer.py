"""A single isolated BEP 5 node, or a libtorrent peer in a separate process."""

import os
from pathlib import Path
import socket
import sys
import time

import libtorrent as lt


LOCAL = "127.0.0.1"
PREFIX = "magnet:?xt=urn:btih:"


def router(btih):
    # No directory of peers or initial seed address. Only announce_peer can
    # create a record. Only a subsequent get_peers for the same BTIH sees it.
    token = os.urandom(12)
    granted = None
    record = None
    delivered = False
    deadline = time.monotonic() + 35
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((LOCAL, 0))
        sock.settimeout(0.1)
        Path("port.tmp").write_text(str(sock.getsockname()[1]), encoding="ascii")
        Path("port.tmp").rename("port")
        while not Path("done").exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("local DHT test did not finish")
            try:
                packet, addr = sock.recvfrom(4096)
            except TimeoutError:
                continue
            query = lt.bdecode(packet)
            if addr[0] != LOCAL or query[b"y"] != b"q":
                raise ValueError("unexpected KRPC source or message")
            method, args = query[b"q"], query[b"a"]
            identity = (addr, args[b"id"])
            reply = {b"id": b"R" * 20}
            if method == b"get_peers":
                # libtorrent bootstraps with a random target and bs=1. Never
                # grant a write token or return peers to maintenance probes.
                if args[b"info_hash"] != btih or args.get(b"bs"):
                    reply[b"nodes"] = b""
                elif record is None:
                    granted = identity
                    reply.update({b"nodes": b"", b"token": token})
                else:
                    if identity[1] == granted[1]:
                        raise ValueError("publisher queried its own record")
                    reply[b"values"] = [record]
                    delivered = True
            elif method == b"announce_peer":
                if (
                    args[b"info_hash"] != btih
                    or identity != granted
                    or args[b"token"] != token
                    or args.get(b"implied_port")
                    or not 0 < args[b"port"] <= 65535
                    or record is not None
                ):
                    raise ValueError("invalid or unexpected publication")
                record = socket.inet_aton(addr[0]) + args[b"port"].to_bytes(2, "big")
                Path("announced").touch()
            elif method == b"find_node":
                reply[b"nodes"] = b""
            elif method != b"ping":
                raise ValueError("unexpected DHT method")
            # Transaction IDs are opaque and differ in length across engines.
            sock.sendto(lt.bencode({b"r": reply, b"t": query[b"t"], b"y": b"r"}), addr)
    if not delivered:
        raise RuntimeError("no other client requested the published BTIH")


def local_session(port):
    # Set the numeric router in the initial settings. libtorrent's default
    # router is a public hostname and explicit routers bypass the IP filter.
    if not 0 < port <= 65535:
        raise ValueError("invalid loopback router port")
    bootstrap = f"{LOCAL}:{port}"
    session = lt.session(
        {
            "listen_interfaces": f"{LOCAL}:0",
            "outgoing_interfaces": LOCAL,
            "enable_dht": False,
            "dht_bootstrap_nodes": bootstrap,
            "dht_read_only": True,
            "apply_filter_to_dht": True,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "enable_incoming_utp": False,
            "enable_outgoing_utp": False,
            "in_enc_policy": 2,
            "out_enc_policy": 2,
            # A separate block connection can arrive before the metadata
            # connection from the same loopback IP has finished closing.
            "allow_multiple_connections_per_ip": True,
            "close_redundant_connections": False,
            "alert_mask": lt.alert.category_t.storage_notification,
        }
    )
    allowed = lt.ip_filter()
    allowed.add_rule("0.0.0.0", "255.255.255.255", 1)
    allowed.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
    allowed.add_rule(LOCAL, LOCAL, 0)
    session.set_ip_filter(allowed)
    if session.get_settings()["dht_bootstrap_nodes"] != bootstrap:
        raise RuntimeError("unexpected DHT bootstrap setting")
    session.apply_settings({"enable_dht": True})
    return session


def exchange(role, uri, btih, port):
    session = local_session(port)
    deadline = time.monotonic() + 25

    def wait(ready, handle=None):
        while time.monotonic() < deadline:
            if ready():
                return
            if handle is not None:
                error = handle.status().errc
                if error.value():
                    raise RuntimeError(error.message())
            time.sleep(0.02)
        raise TimeoutError(f"libtorrent {role} timed out")

    wait(lambda: session.is_dht_running() and session.listen_port() > 0)
    if role == "seed":
        # Gate the one explicit announcement on libtorrent's own disk check.
        params = lt.add_torrent_params()
        params.ti = lt.torrent_info(Path("source.torrent").read_bytes())
        params.flags |= lt.torrent_flags.disable_dht
    elif role == "receive":
        params = lt.parse_magnet_uri(uri)
    else:
        raise ValueError("unknown peer role")
    params.save_path = str(Path.cwd())
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    params.flags |= lt.torrent_flags.disable_pex | lt.torrent_flags.disable_lsd
    params.flags |= lt.torrent_flags.apply_ip_filter
    torrent = session.add_torrent(params)
    # The receiver uses libtorrent's native magnet lookup, never connect_peer.
    wait(lambda: torrent.status().is_seeding, torrent)
    if role == "seed":
        # dht::announce::seed = 1. Publish the explicit TCP port.
        session.dht_announce(lt.sha1_hash(btih), session.listen_port(), 1)
        wait(Path("done").exists, torrent)
    else:
        Path("received.info").write_bytes(torrent.torrent_file().info_section())
        session.pop_alerts()
        torrent.flush_cache()
        wait(
            lambda: any(
                isinstance(alert, lt.cache_flushed_alert) and alert.handle == torrent
                for alert in session.pop_alerts()
            ),
            torrent,
        )
    session.pause()


if __name__ == "__main__":
    if lt.__version__.split(".")[:3] != ["2", "1", "3"]:
        raise RuntimeError("expected libtorrent 2.1.3")
    role, uri = sys.argv[1:3]
    btih = bytes.fromhex(uri.removeprefix(PREFIX))
    if len(btih) != 20 or uri != PREFIX + btih.hex():
        raise ValueError("expected a bare BTIH magnet")
    if role == "router":
        router(btih)
    else:
        exchange(role, uri, btih, int(sys.argv[3]))
