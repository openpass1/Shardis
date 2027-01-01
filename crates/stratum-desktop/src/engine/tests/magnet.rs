use std::{
    io::ErrorKind,
    net::{Ipv4Addr, UdpSocket},
};

use super::*;

const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

fn bare() -> Source {
    Source::Magnet(format!("magnet:?xt=urn:btih:{HASH}&dn=fixture"))
}

fn quiet(router: &UdpSocket) {
    assert_eq!(
        router.recv_from(&mut [0; 512]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn bare_btih_requires_fresh_consent_for_each_backend() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let rq = local(dir).await?;
    let router = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    router.set_nonblocking(true)?;
    for kind in [
        EngineKind::Shardis,
        EngineKind::Rqbit,
        EngineKind::Libtorrent,
    ] {
        let mut engine = client(&dir.join("queue.db"), &rq, dir.join("torrents"), kind)?;
        engine.lookups.nodes.push(router.local_addr()?);
        let question = engine.public_lookup(&bare())?.unwrap();
        assert_eq!(question.hash(), HASH);
        assert!(question.matches(&format!("magnet:?xt=urn:btih:{HASH}&dn=fixture")));
        assert!(!question.matches(&format!("magnet:?xt=urn:btih:{HASH}&dn=different")));
        let error = engine.preview(bare()).await.err().unwrap();
        assert!(error.to_string().contains("разрешение"));

        let first = format!("magnet:?xt=urn:btih:{HASH}");
        let other = "a".repeat(40);
        let ambiguous = Source::Magnet(format!("{first}&%78t=urn:btih:{other}"));
        assert!(engine.public_lookup(&ambiguous).is_err());
        assert!(engine.preview(ambiguous).await.is_err());
        let hybrid = Source::Magnet(format!("{first}&XT=urn:btmh:1220{}", "a".repeat(64)));
        assert_eq!(
            engine.public_lookup(&hybrid).is_ok(),
            kind == EngineKind::Shardis
        );

        let mut settings = engine.queue.settings().clone();
        settings.shardis_dht = false;
        engine.apply(Input::Configure(settings.clone())).await?;
        assert!(engine.public_lookup(&bare()).is_err());
        assert!(engine.preview(bare()).await.is_err());
        settings.shardis_dht = true;
        engine.apply(Input::Configure(settings)).await?;
        assert!(engine.preview_public(question).await.is_err());
        quiet(&router);

        // Only an explicit confirmation can reach our local router.
        let fresh = engine.public_lookup(&bare())?.unwrap();
        let request = tokio::spawn(engine.preview_public(fresh));
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut buffer = [0; 512];
        let len = loop {
            match router.recv_from(&mut buffer) {
                Ok((n, _)) => break n,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    ensure!(Instant::now() < deadline, "no DHT request");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => return Err(error.into()),
            }
        };
        assert!(buffer[..len].windows(9).any(|w| w == b"get_peers"));
        request.abort();
        assert!(request.await.is_err());
        engine.shutdown().await?;
        quiet(&router);
    }
    rq.stop().await;
    Ok(())
}

#[tokio::test]
async fn unreachable_explicit_sources_never_fall_back_to_public_search() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let rq = local(dir).await?;
    let router = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    router.set_nonblocking(true)?;
    let peer = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = peer.local_addr()?;
    drop(peer);
    for kind in [
        EngineKind::Shardis,
        EngineKind::Rqbit,
        EngineKind::Libtorrent,
    ] {
        let mut engine = client(&dir.join("queue.db"), &rq, dir.join("torrents"), kind)?;
        engine.lookups.nodes.push(router.local_addr()?);
        for hint in [format!("x.pe={address}"), format!("tr=http://{address}/")] {
            let source = Source::Magnet(format!("magnet:?xt=urn:btih:{HASH}&{hint}"));
            assert!(engine.public_lookup(&source)?.is_none());
            let error = engine.preview(source).await.err().unwrap();
            let (uri, approval) = engine.retry_lookup(&error).expect("offer a public retry");
            assert!(approval.matches(&uri));
            assert_eq!(approval.hash(), HASH);
            assert!(!error.to_string().contains(&hint));
            engine.lookups.set_enabled(false);
            assert!(engine.retry_lookup(&error).is_none());
            engine.lookups.set_enabled(true);
            assert!(engine.preview_public(approval).await.is_err());
            quiet(&router);
        }
        engine.shutdown().await?;
    }
    rq.stop().await;
    Ok(())
}
