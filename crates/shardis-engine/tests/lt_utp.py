"""Independent TCP-only and uTP-only loopback sources for utp_libtorrent.rs."""

import hashlib
import struct
import sys
from pathlib import Path

import libtorrent as lt
from lt_peer import wait

# The 2.1.3 wheel exposes peer_info.flags but omits the named constant.
# libtorrent/peer_info.hpp defines peer_info::utp_socket as 17_bit.
UTP_SOCKET = getattr(lt.peer_info, "utp_socket", 1 << 17)
IP = "127.0.0.1"


def source(torrent, pieces, utp):
    root = Path("utp" if utp else "tcp")
    root.mkdir()
    have = [i % 2 == int(utp) for i in range(len(pieces))]
    partial = b"".join(p if present else bytes(len(p)) for p, present in zip(pieces, have))
    (root / "fixture.bin").write_bytes(partial)
    session = lt.session({
        "listen_interfaces": IP + ":0",
        "outgoing_interfaces": IP,
        "enable_incoming_tcp": not utp,
        "enable_incoming_utp": utp,
        "enable_outgoing_tcp": False,
        "enable_outgoing_utp": False,
        "enable_dht": False,
        "dht_bootstrap_nodes": "",
        "enable_lsd": False,
        "enable_upnp": False,
        "enable_natpmp": False,
        "in_enc_policy": 2,
        "out_enc_policy": 2,
        "close_redundant_connections": False,
    })
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(torrent)
    params.save_path = str(root.absolute())
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    params.flags |= (lt.torrent_flags.upload_mode | lt.torrent_flags.disable_pex
                     | lt.torrent_flags.disable_dht | lt.torrent_flags.disable_lsd
                     | lt.torrent_flags.override_trackers)
    handle = session.add_torrent(params)
    # Keep both sockets alive until their actual transports have been checked.
    handle.set_upload_limit(4096)
    wait(handle, lambda: handle.status().state == lt.torrent_status.downloading
         and session.listen_port() > 0)
    if list(handle.status().pieces) != have or handle.trackers():
        raise RuntimeError(f"invalid {root} source")
    expected = sum(len(p) for p, present in zip(pieces, have) if present)
    return session, handle, have, expected


def connected(handle, utp):
    peers = handle.get_peer_info()
    if not peers:
        return False
    peer, = peers
    if peer.flags & (lt.peer_info.connecting | lt.peer_info.handshake):
        return False
    if peer.ip[0] != IP or peer.flags & lt.peer_info.outgoing_connection:
        raise RuntimeError("expected an incoming IPv4 loopback connection")
    if bool(peer.flags & UTP_SOCKET) != utp:
        raise RuntimeError(f"wrong transport for utp={utp}, flags={peer.flags:#x}")
    return True


def main(piece_size, length):
    data = bytes(i % 251 + 1 for i in range(length))
    pieces = [data[i:i + piece_size] for i in range(0, length, piece_size)]
    info = {
        b"name": b"fixture.bin",
        b"piece length": piece_size,
        b"pieces": b"".join(hashlib.sha1(piece).digest() for piece in pieces),
        b"length": length,
    }
    torrent = lt.bencode({b"info": info})
    peers = [source(torrent, pieces, utp) for utp in (False, True)]
    ports = struct.pack("!HH", *(s.listen_port() for s, _, _, _ in peers))
    Path("ready.tmp").write_bytes(ports + torrent)
    Path("ready.tmp").rename("ready.bin")
    wait(peers[0][1], lambda: connected(peers[0][1], False) and connected(peers[1][1], True))
    for _, handle, _, _ in peers:
        handle.set_upload_limit(0)
    wait(peers[0][1], Path("received").exists)
    for session, handle, have, expected in peers:
        status = handle.status()
        if (list(status.pieces) != have or status.total_payload_download
                or status.total_payload_upload != expected):
            raise RuntimeError(f"invalid source state, sent {status.total_payload_upload} of {expected}")
        session.pause()


if __name__ == "__main__":
    main(*map(int, sys.argv[1:]))
