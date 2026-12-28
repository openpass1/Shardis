"""uTP-only libtorrent receiver for the incoming Shardis upload test."""

import hashlib
import sys
from pathlib import Path

import libtorrent as lt
from lt_peer import wait
from lt_utp import IP, UTP_SOCKET


def connected(handle, endpoint):
    peers = handle.get_peer_info()
    if not peers:
        return False
    peer, = peers
    if peer.flags & (lt.peer_info.connecting | lt.peer_info.handshake):
        return False
    if (peer.ip != endpoint or not peer.flags & lt.peer_info.outgoing_connection
            or not peer.flags & UTP_SOCKET):
        raise RuntimeError(f"expected outgoing uTP to Shardis, flags={peer.flags:#x}")
    return True


def main(port, piece_size, length):
    data = bytes(i % 251 + 1 for i in range(length))
    info = {
        b"name": b"fixture.bin",
        b"piece length": piece_size,
        b"pieces": b"".join(hashlib.sha1(data[i:i + piece_size]).digest()
                            for i in range(0, length, piece_size)),
        b"length": length,
    }
    torrent = lt.bencode({b"info": info})
    Path("fixture.torrent").write_bytes(torrent)
    target = Path("target")
    target.mkdir()
    session = lt.session({
        "listen_interfaces": IP + ":0",
        "outgoing_interfaces": IP,
        "enable_incoming_tcp": False,
        "enable_outgoing_tcp": False,
        "enable_incoming_utp": False,
        "enable_outgoing_utp": True,
        "enable_dht": False,
        "dht_bootstrap_nodes": "",
        "enable_lsd": False,
        "enable_upnp": False,
        "enable_natpmp": False,
        "in_enc_policy": 2,
        "out_enc_policy": 2,
        "alert_mask": lt.alert.category_t.storage_notification,
    })
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(torrent)
    params.save_path = str(target.absolute())
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    params.flags |= (lt.torrent_flags.disable_pex | lt.torrent_flags.disable_dht
                     | lt.torrent_flags.disable_lsd | lt.torrent_flags.override_trackers)
    handle = session.add_torrent(params)
    wait(handle, lambda: handle.status().state == lt.torrent_status.downloading)
    if handle.trackers() or any(handle.status().pieces):
        raise RuntimeError("expected an empty receiver without trackers")
    endpoint = (IP, port)
    handle.connect_peer(endpoint)
    wait(handle, lambda: connected(handle, endpoint))
    Path("transport-ok").touch(exist_ok=False)
    wait(handle, lambda: handle.status().is_seeding)
    status = handle.status()
    if status.total_payload_download != length or status.total_payload_upload:
        raise RuntimeError(f"unexpected payload, received {status.total_payload_download} of {length}")
    session.pop_alerts()
    handle.flush_cache()
    wait(handle, lambda: any(isinstance(a, lt.cache_flushed_alert) and a.handle == handle
                            for a in session.pop_alerts()))
    if (target / "fixture.bin").read_bytes() != data:
        raise RuntimeError("libtorrent received different data")
    # Drop the torrent connection while the UDP reactor is still alive.
    # Destroying the entire session here can lose the final uTP datagram.
    handle.pause()
    wait(handle, Path("upload-closed").exists)
    session.pause()


if __name__ == "__main__":
    main(*map(int, sys.argv[1:]))
