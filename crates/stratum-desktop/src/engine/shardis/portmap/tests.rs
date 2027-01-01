//! All I/O uses fake gateways at dynamically allocated loopback endpoints.
//! No test performs SSDP, looks up the current route or changes a real router.
use super::*;
use reqwest::Url;
use std::net::{IpAddr, Ipv4Addr};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UdpSocket},
    time::timeout,
};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const ROUTE: Route = Route {
    router: LOCAL,
    client: LOCAL,
};
const PORT: u16 = 51413;

fn binding() -> Binding {
    Binding {
        route: ROUTE,
        port: PORT,
        tag: "Shardis-test".into(),
    }
}

#[test]
fn status_covers_both_protocols_and_drop_wakes_the_worker() {
    let (tx, rx) = watch::channel(Report::both(State::Pending, true));
    let lease = Lease(rx);
    assert_eq!(lease.status_code(), "pending");
    let partial = Report {
        tcp: State::Failed(Failure::Busy),
        udp: Some(State::NatPmp(60)),
    };
    assert_eq!(partial.refresh(), Duration::from_secs(30));
    tx.send_replace(partial);
    assert_eq!(lease.status_code(), "partial");
    tx.send_replace(Report::both(State::Upnp(120), false));
    assert_eq!(lease.status_code(), "mapped");
    drop(lease);
    assert!(tx.is_closed());
    assert_eq!(start(0, false).status_code(), "unavailable");
}

#[test]
fn route_uses_the_lowest_metric_and_requires_a_direct_hop() {
    let routes = "Iface Destination Gateway Flags RefCnt Use Metric Mask
eth0 00000000 0101A8C0 0003 0 0 100 00000000
eth0 0001A8C0 00000000 0001 0 0 0 00FFFFFF
eth1 00000000 0100000A 0003 0 0 10 00000000
eth1 0000000A 00000000 0001 0 0 0 00FFFFFF";
    assert_eq!(
        route::linux_gateway(routes),
        Some(Ipv4Addr::from(0x0100000au32.to_ne_bytes()))
    );
    assert!(
        route::linux_gateway(routes.replace("eth1 0000000A", "eth2 0000000A").as_str()).is_none()
    );
    assert!(route::linux_gateway("malformed").is_none());
}

#[test]
fn only_the_selected_gateway_can_advertise_its_own_http_endpoint() {
    let packet = |url: &str| format!("HTTP/1.1 200 OK\r\nLoCaTioN: {url}\r\n\r\n");
    let local = "http://127.0.0.1:5000/root.xml";
    assert_eq!(
        upnp::location(ROUTE, LOCAL.into(), packet(local).as_bytes())
            .unwrap()
            .as_str(),
        local
    );
    assert!(
        upnp::location(
            ROUTE,
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            packet(local).as_bytes()
        )
        .is_none()
    );
    for url in [
        "http://127.0.0.2/other",
        "http://localhost/",
        "https://127.0.0.1/",
        "http://user@127.0.0.1/",
        "http://127.0.0.1/\r\nLocation: http://127.0.0.1/other",
    ] {
        assert!(upnp::location(ROUTE, LOCAL.into(), packet(url).as_bytes()).is_none());
    }
}

async fn nat_pmp_reply(protocol: Protocol, opcode: u8, reply: &[u8]) -> Result<u32> {
    grant_reply(
        protocol,
        opcode,
        reply,
        &mut nat_pmp::UnusedGrants::default(),
    )
    .await
}

async fn grant_reply(
    protocol: Protocol,
    opcode: u8,
    reply: &[u8],
    unused: &mut nat_pmp::UnusedGrants,
) -> Result<u32> {
    let socket = UdpSocket::bind((LOCAL, 0)).await.unwrap();
    let service = socket.local_addr().unwrap().port();
    let (tx, _rx) = watch::channel(Report::both(State::Pending, false));
    let binding = binding();
    let client = nat_pmp::exchange(&binding, protocol, service, &tx, unused);
    let server = async {
        let mut buf = [0; 13];
        let (n, src) = socket.recv_from(&mut buf).await.unwrap();
        assert_eq!(n, 12);
        assert_eq!(buf[..4], [0, opcode, 0, 0]);
        assert_eq!(buf[4..6], PORT.to_be_bytes());
        assert_eq!(buf[6..8], PORT.to_be_bytes());
        assert_eq!(buf[8..12], SECONDS.to_be_bytes());
        socket.send_to(reply, src).await.unwrap();
    };
    timeout(Duration::from_secs(4), async {
        tokio::join!(client, server).0
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn nat_pmp_accepts_only_matching_finite_grants() {
    let mut reply = [0; 16];
    reply[1] = 130;
    reply[8..10].copy_from_slice(&PORT.to_be_bytes());
    reply[10..12].copy_from_slice(&PORT.to_be_bytes());
    reply[12..].copy_from_slice(&90_u32.to_be_bytes());
    assert_eq!(nat_pmp_reply(Protocol::Tcp, 2, &reply).await, Ok(90));
    reply[1] = 129;
    assert_eq!(nat_pmp_reply(Protocol::Udp, 1, &reply).await, Ok(90));
    assert_eq!(
        nat_pmp_reply(Protocol::Tcp, 2, &reply).await,
        Err(Failure::Invalid)
    );
    assert_eq!(
        nat_pmp_reply(Protocol::Udp, 1, &reply[..15]).await,
        Err(Failure::Invalid)
    );
    for (index, failure) in [
        (8, Failure::Invalid),
        (10, Failure::OtherPort),
        (3, Failure::Refused),
        (15, Failure::Lifetime),
    ] {
        let mut bad = reply;
        bad[index] = 0;
        if index == 3 {
            bad[index] = 2;
        }
        assert_eq!(nat_pmp_reply(Protocol::Udp, 1, &bad).await, Err(failure));
    }
}

#[tokio::test]
async fn nat_pmp_waits_for_each_unusable_grant_to_expire_without_renewing_it() {
    use std::time::Instant;

    let mut unused = nat_pmp::UnusedGrants::default();
    let mut reply = [0; 16];
    reply[1] = 130;
    reply[8..10].copy_from_slice(&PORT.to_be_bytes());
    reply[10..12].copy_from_slice(&(PORT + 1).to_be_bytes());
    reply[12..].copy_from_slice(&120_u32.to_be_bytes());
    let start = Instant::now();
    assert_eq!(
        grant_reply(Protocol::Tcp, 2, &reply, &mut unused).await,
        Err(Failure::OtherPort)
    );
    let tcp_received = Instant::now();

    // The short UDP renewal interval must not extend the unwanted TCP rule.
    reply[1] = 129;
    reply[10..12].copy_from_slice(&PORT.to_be_bytes());
    reply[12..].copy_from_slice(&30_u32.to_be_bytes());
    assert_eq!(
        grant_reply(Protocol::Udp, 1, &reply, &mut unused).await,
        Ok(30)
    );
    for seconds in [15, 60, 119] {
        assert_eq!(
            unused.blocked(ROUTE, Protocol::Tcp, start + Duration::from_secs(seconds)),
            Some(Failure::OtherPort)
        );
    }
    assert_eq!(
        unused.blocked(
            ROUTE,
            Protocol::Tcp,
            tcp_received + Duration::from_secs(120)
        ),
        None
    );

    // Check an actual retry against a silent fixture. No mapping request
    // (including a lifetime-zero delete) may reach the fixture.
    let socket = UdpSocket::bind((LOCAL, 0)).await.unwrap();
    let service = socket.local_addr().unwrap().port();
    let (tx, _rx) = watch::channel(Report::both(State::Pending, true));
    let binding = binding();
    let mut buf = [0; 12];
    tokio::select! {
        result = nat_pmp::exchange(&binding, Protocol::Tcp, service, &tx, &mut unused) => assert_eq!(result, Err(Failure::OtherPort)),
        _ = socket.recv_from(&mut buf) => panic!("renewed an unused grant"),
    }

    // An excessive lifetime can outlast the requested lease. Its deadline
    // is based on the response and must not overwrite the TCP deadline.
    reply[12..].copy_from_slice(&3600_u32.to_be_bytes());
    assert_eq!(
        grant_reply(Protocol::Udp, 1, &reply, &mut unused).await,
        Err(Failure::Lifetime)
    );
    let udp_received = Instant::now();
    assert_eq!(
        unused.blocked(ROUTE, Protocol::Tcp, start + RETRY),
        Some(Failure::OtherPort)
    );
    assert_eq!(
        unused.blocked(ROUTE, Protocol::Udp, start + Duration::from_secs(3599)),
        Some(Failure::Lifetime)
    );
    assert_eq!(
        unused.blocked(
            ROUTE,
            Protocol::Udp,
            udp_received + Duration::from_secs(3600)
        ),
        None
    );
    let next_network = Route {
        router: Ipv4Addr::new(127, 0, 0, 2),
        ..ROUTE
    };
    assert_eq!(
        unused.blocked(next_network, Protocol::Udp, udp_received),
        None
    );
}

const TYPE: &str = "urn:schemas-upnp-org:service:WANIPConnection:1";
const LOOKUP: &str = "GetSpecificPortMappingEntry";
const ADD: &str = "AddPortMapping";
const DELETE: &str = "DeletePortMapping";

type Step = (&'static str, u16, String);

fn description(control: &str) -> Step {
    (
        "GET",
        200,
        format!(
            "<root><device><serviceList><service><serviceType>{TYPE}</serviceType>\
         <controlURL>{control}</controlURL></service></serviceList></device></root>"
        ),
    )
}

fn envelope(body: &str) -> String {
    format!(
        "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\">\
             <s:Body>{body}</s:Body></s:Envelope>"
    )
}

fn fault(action: &'static str, code: u16) -> Step {
    (
        action,
        500,
        envelope(&format!(
            "<s:Fault><detail><UPnPError><errorCode>{code}</errorCode></UPnPError></detail></s:Fault>"
        )),
    )
}

fn accepted(action: &'static str) -> Step {
    (
        action,
        200,
        envelope(&format!("<u:{action}Response xmlns:u=\"{TYPE}\"/>")),
    )
}

fn entry(tag: &str, seconds: u32) -> Step {
    (
        LOOKUP,
        200,
        envelope(&format!(
            "<u:{LOOKUP}Response xmlns:u=\"{TYPE}\">\
         <NewInternalClient>127.0.0.1</NewInternalClient><NewInternalPort>{PORT}</NewInternalPort>\
         <NewPortMappingDescription>{tag}</NewPortMappingDescription><NewEnabled>1</NewEnabled>\
         <NewLeaseDuration>{seconds}</NewLeaseDuration></u:{LOOKUP}Response>"
        )),
    )
}

// Scripted HTTP/1.1 server. A write when only reads are expected fails
// the request sequence, even if the caller ignores the cleanup result.
async fn serve(steps: Vec<Step>) -> (Url, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind((LOCAL, 0)).await.unwrap();
    let url = Url::parse(&format!(
        "http://{}/dir/root.xml",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let task = tokio::spawn(async move {
        for (action, status, body) in steps {
            let (socket, _) = timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            let mut size = 0;
            let mut soap = String::new();
            loop {
                let mut header = String::new();
                assert_ne!(socket.read_line(&mut header).await.unwrap(), 0);
                if header == "\r\n" {
                    break;
                }
                let (key, value) = header.split_once(':').unwrap();
                if key.eq_ignore_ascii_case("content-length") {
                    size = value.trim().parse::<usize>().unwrap();
                } else if key.eq_ignore_ascii_case("soapaction") {
                    soap = value.trim().to_owned();
                }
            }
            if action == "GET" {
                assert_eq!(line, "GET /dir/root.xml HTTP/1.1\r\n");
            } else {
                assert_eq!(line, "POST /dir/control HTTP/1.1\r\n");
                assert_eq!(soap, format!("\"{TYPE}#{action}\""));
                let mut data = vec![0; size];
                socket.read_exact(&mut data).await.unwrap();
                let xml = String::from_utf8(data).unwrap();
                roxmltree::Document::parse(&xml).unwrap();
                assert!(xml.contains(&format!("<NewExternalPort>{PORT}</NewExternalPort>")));
                assert!(xml.contains("<NewProtocol>TCP</NewProtocol>"));
                if action == ADD {
                    assert!(xml.contains("<NewInternalClient>127.0.0.1</NewInternalClient>"));
                    assert!(xml.contains(
                        "<NewPortMappingDescription>Shardis-test</NewPortMappingDescription>"
                    ));
                    assert!(
                        xml.contains(&format!("<NewLeaseDuration>{SECONDS}</NewLeaseDuration>"))
                    );
                }
            }
            let response = format!(
                "HTTP/1.1 {status} Reply\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });
    (url, task)
}

#[tokio::test]
async fn igd_allocates_renews_and_rechecks_before_deleting() {
    let (url, server) = serve(vec![
        description("control"),
        fault(LOOKUP, 714),
        accepted(ADD),
        entry("Shardis-test", 119),
        entry("Shardis-test", 58),
        accepted(ADD),
        entry("Shardis-test", 120),
        entry("Shardis-test", 110),
        accepted(DELETE),
    ])
    .await;
    let service = upnp::Service::fetch(ROUTE, url).await.unwrap();
    let (tx, _rx) = watch::channel(Report::both(State::Pending, false));
    for seconds in [119, 120] {
        assert_eq!(
            service.renew(&binding(), Protocol::Tcp, &tx).await,
            Ok(seconds)
        );
    }
    service.release(&binding(), Protocol::Tcp).await;
    server.await.unwrap();
}

#[tokio::test]
async fn igd_never_replaces_or_deletes_a_foreign_rule_or_retries_permanent() {
    let (url, server) = serve(vec![
        description("control"),
        entry("Shardis-old", 120),
        entry("Shardis-old", 120),
        fault(LOOKUP, 401),
        fault(LOOKUP, 714),
        fault(ADD, 725),
        fault(LOOKUP, 714),
        accepted(ADD),
        entry("Shardis-test", 0),
        entry("Shardis-test", 0),
        accepted(DELETE),
        fault(LOOKUP, 714),
    ])
    .await;
    let service = upnp::Service::fetch(ROUTE, url).await.unwrap();
    let (tx, rx) = watch::channel(Report::both(State::Pending, false));
    assert_eq!(
        service.renew(&binding(), Protocol::Tcp, &tx).await,
        Err(Failure::Busy)
    );
    service.release(&binding(), Protocol::Tcp).await;
    for failure in [Failure::Refused, Failure::Lifetime, Failure::Lifetime] {
        assert_eq!(
            service.renew(&binding(), Protocol::Tcp, &tx).await,
            Err(failure)
        );
    }
    drop(rx);
    assert_eq!(
        service.renew(&binding(), Protocol::Tcp, &tx).await,
        Err(Failure::NoWorker)
    );
    server.await.unwrap();
}

#[tokio::test]
async fn igd_rejects_foreign_control_urls_and_oversized_descriptions() {
    for step in [
        description("//127.0.0.2/control"),
        (
            "GET",
            200,
            "<root><URLBase>http://127.0.0.2</URLBase></root>".into(),
        ),
        ("GET", 200, "x".repeat(65537)),
        (
            "GET",
            200,
            "<!DOCTYPE root [<!ENTITY x 'test'>]><root>&x;</root>".into(),
        ),
    ] {
        let (url, server) = serve(vec![step]).await;
        assert!(upnp::Service::fetch(ROUTE, url).await.is_err());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn waiting_listener_acquires_freed_slot_and_stop_cancels_wait() {
    let semaphore = super::Semaphore::new(32);
    let all = semaphore.acquire_many(32).await.unwrap();
    let (tx, rx) = super::watch::channel(super::Report::both(super::State::Pending, true));
    let wait = super::admission(&semaphore, &tx);
    tokio::pin!(wait);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(5), &mut wait)
            .await
            .is_err()
    );
    drop(all);
    let slot = wait.await.unwrap();
    assert_eq!(semaphore.available_permits(), 31);
    drop(rx);
    assert!(super::admission(&semaphore, &tx).await.is_none());
    drop(slot);
    assert_eq!(semaphore.available_permits(), 32);
}
