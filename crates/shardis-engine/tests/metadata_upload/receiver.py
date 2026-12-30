"""A clean libtorrent receiver given only a BTIH and one loopback endpoint."""

from pathlib import Path
import sys
import time

import libtorrent as lt


def main(btih, port):
    session = lt.session(
        {
            "listen_interfaces": "127.0.0.1:0",
            "outgoing_interfaces": "127.0.0.1",
            "enable_dht": False,
            "dht_bootstrap_nodes": "",
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "enable_incoming_utp": False,
            "enable_outgoing_utp": False,
            "in_enc_policy": 2,
            "out_enc_policy": 2,
            "close_redundant_connections": False,
            "alert_mask": lt.alert.category_t.storage_notification,
        }
    )
    params = lt.parse_magnet_uri(f"magnet:?xt=urn:btih:{btih}")
    params.save_path = str(Path.cwd())
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    params.flags |= lt.torrent_flags.disable_pex
    target = session.add_torrent(params)
    deadline = time.monotonic() + 15

    def wait(ready):
        while time.monotonic() < deadline:
            if ready():
                return
            err = target.status().errc
            if err.value():
                raise RuntimeError(err.message())
            time.sleep(0.02)
        raise TimeoutError(target.status().state)

    wait(lambda: target.status().state == lt.torrent_status.downloading_metadata)
    target.connect_peer(("127.0.0.1", port))
    wait(lambda: target.status().is_seeding)
    Path("received.info").write_bytes(target.torrent_file().info_section())
    session.pop_alerts()
    target.flush_cache()
    wait(
        lambda: any(
            isinstance(alert, lt.cache_flushed_alert) and alert.handle == target
            for alert in session.pop_alerts()
        )
    )
    session.pause()


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]))
