//! End-to-end discovery between independent desktop queues. The only
//! shared inputs are the copied magnet and a loopback bootstrap node.
use std::net::Ipv4Addr;

use librqbit_sha1_wrapper::{ISha1, Sha1};
use tokio::{net::UdpSocket, time::timeout};

use super::*;

const WAIT: Duration = Duration::from_secs(15);

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.db"))?,
        Backend::Shardis(shardis::Session::new(true)),
        home.join("profile/torrents"),
    )
}

fn fixture(first: &[u8], second: &[u8]) -> Vec<u8> {
    const PIECE: usize = 16384;
    let data = [first, second].concat();
    let hashes = data.len().div_ceil(PIECE) * 20;
    let mut bytes = format!(
        "d4:infod5:filesld6:lengthi{}e4:pathl5:a.bineed6:lengthi{}e4:pathl5:b.bineee4:name4:pair12:piece lengthi{PIECE}e6:pieces{hashes}:",
        first.len(),
        second.len()
    )
    .into_bytes();
    for chunk in data.chunks(PIECE) {
        let mut hash = Sha1::new();
        hash.update(chunk);
        bytes.extend_from_slice(&hash.finish());
    }
    bytes.extend(b"ee");
    bytes
}

async fn seeding(engine: &mut Engine) -> Result<()> {
    let deadline = Instant::now() + WAIT;
    loop {
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        match entry.status() {
            Status::Seeding => return Ok(()),
            Status::Failed(message) => anyhow::bail!("{message}"),
            _ => ensure!(Instant::now() < deadline, "did not reach seeding"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Query {
    body: Vec<u8>,
    sender: SocketAddr,
    tx: [u8; 4],
}

async fn query(node: &UdpSocket, hash: &[u8]) -> Result<Query> {
    let mut raw = [0; 512];
    let (len, sender) = timeout(WAIT, node.recv_from(&mut raw)).await??;
    assert_eq!(sender.ip(), Ipv4Addr::LOCALHOST);
    let (_, packet) = raw[..len]
        .strip_prefix(b"d1:ad2:id20:")
        .unwrap()
        .split_first_chunk::<20>()
        .unwrap();
    let (args, tx) = packet
        .strip_prefix(b"9:info_hash20:")
        .unwrap()
        .strip_prefix(hash)
        .unwrap()
        .strip_suffix(b"1:y1:qe")
        .unwrap()
        .split_last_chunk()
        .unwrap();
    let body = args.strip_suffix(b"2:roi1e1:t4:").unwrap().to_vec();
    Ok(Query {
        body,
        sender,
        tx: *tx,
    })
}

async fn reply(node: &UdpSocket, request: &Query, fields: &[u8]) -> Result<()> {
    let packet = [
        b"d1:rd2:id20:".as_slice(),
        &[7; 20],
        fields,
        b"e1:t4:",
        &request.tx,
        b"1:y1:re",
    ]
    .concat();
    node.send_to(&packet, request.sender).await?;
    Ok(())
}

// The node learns the TCP port exclusively from the announcement, never
// from a test hook or the local torrent object.
async fn record(node: &UdpSocket, hash: &[u8]) -> Result<SocketAddr> {
    let get = query(node, hash).await?;
    assert_eq!(get.body, b"4:wantl2:n4ee1:q9:get_peers");
    reply(node, &get, b"5:nodes0:5:token4:seed").await?;
    let announce = query(node, hash).await?;
    assert_eq!(announce.sender, get.sender);
    let raw = announce
        .body
        .strip_prefix(b"4:porti")
        .unwrap()
        .strip_suffix(b"e5:token4:seede1:q13:announce_peer")
        .unwrap();
    let port = std::str::from_utf8(raw)?.parse()?;
    assert_ne!(port, 0);
    Ok(SocketAddr::new(announce.sender.ip(), port))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_magnet_finds_first_seed_and_verifies_both_files() -> Result<()> {
    let origin = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let source = origin.path().join("original");
    let output = target.path().join("download");
    fs::create_dir(&source)?;
    fs::create_dir(&output)?;
    // The first piece crosses a file boundary.
    let a = vec![0x52; 13001];
    let b = vec![0x19; 48001];
    fs::write(source.join("a.bin"), &a)?;
    fs::write(source.join("b.bin"), &b)?;
    let bytes = fixture(&a, &b);
    let path = origin.path().join("pair.torrent");
    fs::write(&path, &bytes)?;

    let node = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let mut seed = open(origin.path())?;
    let Backend::Shardis(session) = &seed.backend else {
        unreachable!()
    };
    session.use_test_node(node.local_addr()?);
    let preview = seed.preview(Source::File(path)).await?;
    assert!(preview.peers.is_empty() && preview.meta.trackers.is_empty());
    let hash = data_encoding::HEXLOWER.decode(preview.meta.key.as_bytes())?;
    let uri = preview.meta.magnet();
    let expected = format!("magnet:?xt=urn:btih:{}&dn=pair", preview.meta.key);
    assert_eq!(uri, expected);
    let plan = seed.plan(&preview, &source, vec![0, 1], false)?;
    seed.commit(&preview, plan).await?;
    seeding(&mut seed).await?;
    let advertised = record(&node, &hash).await?;
    assert_eq!(advertised, listen_addr(&seed));

    let mut client = open(target.path())?;
    assert!(client.meta.is_empty() && client.queue.entries().is_empty());
    client.lookups.nodes.push(node.local_addr()?);
    let question = client.public_lookup(&Source::Magnet(uri))?.unwrap();
    assert_eq!(question.hash(), preview.meta.key);
    let received = tokio::spawn(client.preview_public(question));
    let lookup = query(&node, &hash).await?;
    assert_eq!(lookup.body, b"4:wantl2:n42:n6ee1:q9:get_peers");
    let mut fields = b"6:valuesl6:".to_vec();
    fields.extend(Ipv4Addr::LOCALHOST.octets());
    fields.extend(advertised.port().to_be_bytes());
    fields.push(b'e');
    reply(&node, &lookup, &fields).await?;
    let received = timeout(WAIT, received).await???;
    assert_eq!(received.peers, [advertised]);
    assert_eq!(received.bytes, bytes);
    assert_eq!(received.meta.key, preview.meta.key);
    assert_eq!(received.selected, [0, 1]);
    let plan = client.plan(&received, &output, received.selected.clone(), false)?;
    client.commit(&received, plan).await?;
    seeding(&mut client).await?;
    client.shutdown().await?;
    seed.shutdown().await?;
    for folder in [&source, &output] {
        assert_eq!(fs::read(folder.join("a.bin"))?, a);
        assert_eq!(fs::read(folder.join("b.bin"))?, b);
    }
    Ok(())
}
