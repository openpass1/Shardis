//! UPnP IGD over IPv4. SSDP and XML are untrusted even on a home LAN.
//! No DNS, proxy, redirects, external entities or permanent lease fallback.
use std::{
    net::{IpAddr, Ipv4Addr},
    time::Duration,
};

use reqwest::{Client, RequestBuilder, StatusCode, Url, redirect};
use roxmltree::{Document, Node, ParsingOptions};
use tokio::{net::UdpSocket, sync::watch, time::timeout};

use super::{Binding, Failure, Protocol, Report, Result, Route, SECONDS};

const TYPES: [&str; 3] = [
    "urn:schemas-upnp-org:service:WANIPConnection:2",
    "urn:schemas-upnp-org:service:WANIPConnection:1",
    "urn:schemas-upnp-org:service:WANPPPConnection:1",
];
const SOAP: &str = "http://schemas.xmlsoap.org/soap/envelope/";
const LOOKUP: &str = "GetSpecificPortMappingEntry";
const ADD: &str = "AddPortMapping";
const DELETE: &str = "DeletePortMapping";
const LIMIT: usize = 64 * 1024;

pub(super) struct Service {
    http: Client,
    control: Url,
    kind: &'static str,
}

fn endpoint(router: Ipv4Addr, base: Option<&Url>, path: &str) -> Result<Url> {
    let url = match base {
        Some(base) => base.join(path),
        None => Url::parse(path),
    }
    .map_err(|_| Failure::Invalid)?;
    if url.scheme() != "http"
        || url.host_str() != Some(router.to_string().as_str())
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
    {
        return Err(Failure::Invalid);
    }
    Ok(url)
}

pub(super) fn location(route: Route, sender: IpAddr, packet: &[u8]) -> Option<Url> {
    if sender != IpAddr::V4(route.router) {
        return None;
    }
    let mut lines = std::str::from_utf8(packet).ok()?.lines();
    let mut status = lines.next()?.split_ascii_whitespace();
    if status.next()? != "HTTP/1.1" || status.next()? != "200" {
        return None;
    }
    let mut locations = lines
        .take_while(|line| !line.is_empty())
        .filter_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("location").then_some(value.trim())
        });
    let url = endpoint(route.router, None, locations.next()?).ok()?;
    locations.next().is_none().then_some(url)
}

async fn search(route: Route) -> Option<Url> {
    const SEARCH: &[u8] = b"M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\n\
        MAN: \"ssdp:discover\"\r\nMX: 1\r\n\
        ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
    let socket = UdpSocket::bind((route.client, 0)).await.ok()?;
    socket.set_multicast_ttl_v4(1).ok()?;
    socket.set_multicast_loop_v4(false).ok()?;
    socket
        .send_to(SEARCH, (Ipv4Addr::new(239, 255, 255, 250), 1900))
        .await
        .ok()?;
    let mut packet = [0; 4096];
    for _ in 0..32 {
        let (n, sender) = socket.recv_from(&mut packet).await.ok()?;
        if n < packet.len()
            && let Some(url) = location(route, sender.ip(), &packet[..n])
        {
            return Some(url);
        }
    }
    None
}

pub(super) async fn discover(route: Route) -> Result<Option<Service>> {
    match timeout(Duration::from_millis(1500), search(route)).await {
        Ok(Some(url)) => Service::fetch(route, url).await.map(Some),
        _ => Ok(None),
    }
}

async fn request(builder: RequestBuilder) -> Result<(StatusCode, String)> {
    let mut response = builder.send().await.map_err(|_| Failure::NoReply)?;
    let status = response.status();
    if !matches!(status, StatusCode::OK | StatusCode::INTERNAL_SERVER_ERROR) {
        return Err(Failure::Refused);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Failure::NoReply)? {
        if chunk.len() > LIMIT - bytes.len() {
            return Err(Failure::Invalid);
        }
        bytes.extend_from_slice(&chunk);
    }
    let xml = String::from_utf8(bytes).map_err(|_| Failure::Invalid)?;
    Ok((status, xml))
}

fn parse(xml: &str) -> Result<Document<'_>> {
    Document::parse_with_options(
        xml,
        ParsingOptions {
            allow_dtd: false,
            nodes_limit: 4096,
            ..Default::default()
        },
    )
    .map_err(|_| Failure::Invalid)
}

fn child<'a, 'b>(node: Node<'a, 'b>, name: &str) -> Result<Node<'a, 'b>> {
    let mut matches = node.children().filter(|n| n.has_tag_name(name));
    let first = matches.next().ok_or(Failure::Invalid)?;
    if matches.next().is_some() {
        return Err(Failure::Invalid);
    }
    Ok(first)
}

fn field<'a>(node: Node<'a, '_>, name: &str) -> Result<&'a str> {
    let value = child(node, name)?;
    if value.children().count() != 1 {
        return Err(Failure::Invalid);
    }
    value.text().map(str::trim).ok_or(Failure::Invalid)
}

impl Service {
    pub(super) async fn fetch(route: Route, url: Url) -> Result<Self> {
        let url = endpoint(route.router, None, url.as_str())?;
        let http = Client::builder()
            .http1_only()
            .no_proxy()
            .redirect(redirect::Policy::none())
            .local_address(IpAddr::V4(route.client))
            .timeout(Duration::from_secs(2))
            .build()
            .map_err(|_| Failure::NoWorker)?;
        let (status, xml) = request(http.get(url.clone())).await?;
        if status != StatusCode::OK {
            return Err(Failure::Refused);
        }
        let doc = parse(&xml)?;
        let root = doc.root_element();
        let base = if root.children().any(|n| n.has_tag_name("URLBase")) {
            endpoint(route.router, None, field(root, "URLBase")?)?
        } else {
            url
        };
        for kind in TYPES {
            for service in root.descendants().filter(|n| n.has_tag_name("service")) {
                if field(service, "serviceType") == Ok(kind) {
                    let control =
                        endpoint(route.router, Some(&base), field(service, "controlURL")?)?;
                    return Ok(Self {
                        http,
                        control,
                        kind,
                    });
                }
            }
        }
        Err(Failure::Invalid)
    }

    async fn action(
        &self,
        binding: &Binding,
        protocol: Protocol,
        action: &str,
    ) -> Result<(StatusCode, String)> {
        let port = binding.port;
        let transport = match protocol {
            Protocol::Tcp => "TCP",
            Protocol::Udp => "UDP",
        };
        // All interpolated values are locally generated or allowlisted.
        let extra = if action == ADD {
            format!(
                "<NewInternalPort>{port}</NewInternalPort>\
                 <NewInternalClient>{}</NewInternalClient><NewEnabled>1</NewEnabled>\
                 <NewPortMappingDescription>{}</NewPortMappingDescription>\
                 <NewLeaseDuration>{SECONDS}</NewLeaseDuration>",
                binding.route.client, binding.tag,
            )
        } else {
            String::new()
        };
        let kind = self.kind;
        let body = format!(
            "<?xml version=\"1.0\"?>\
             <s:Envelope xmlns:s=\"{SOAP}\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\">\
             <s:Body><u:{action} xmlns:u=\"{kind}\"><NewRemoteHost></NewRemoteHost>\
             <NewExternalPort>{port}</NewExternalPort><NewProtocol>{transport}</NewProtocol>\
             {extra}</u:{action}></s:Body></s:Envelope>"
        );
        request(
            self.http
                .post(self.control.clone())
                .header("Content-Type", "text/xml; charset=\"utf-8\"")
                .header("SOAPAction", format!("\"{kind}#{action}\""))
                .body(body),
        )
        .await
    }

    // Only a well-formed 714 fault means "free". A timeout, denied query
    // or malformed response never authorizes an AddPortMapping.
    fn reply<'a, 'b>(
        &self,
        doc: &'a Document<'b>,
        status: StatusCode,
        action: &str,
    ) -> Result<Option<Node<'a, 'b>>> {
        let envelope = doc.root_element();
        let body = child(envelope, "Body")?;
        if !envelope.has_tag_name((SOAP, "Envelope")) || !body.has_tag_name((SOAP, "Body")) {
            return Err(Failure::Invalid);
        }
        let mut elements = body.children().filter(Node::is_element);
        let reply = elements.next().ok_or(Failure::Invalid)?;
        if elements.next().is_some() {
            return Err(Failure::Invalid);
        }
        if status == StatusCode::INTERNAL_SERVER_ERROR && reply.has_tag_name((SOAP, "Fault")) {
            let error = child(child(reply, "detail")?, "UPnPError")?;
            return match field(error, "errorCode")? {
                "714" if action == LOOKUP => Ok(None),
                "718" => Err(Failure::Busy),
                "725" => Err(Failure::Lifetime),
                _ => Err(Failure::Refused),
            };
        }
        let name = format!("{action}Response");
        if status != StatusCode::OK || !reply.has_tag_name((self.kind, name.as_str())) {
            return Err(Failure::Invalid);
        }
        Ok(Some(reply))
    }

    async fn lookup(&self, binding: &Binding, protocol: Protocol) -> Result<Option<u32>> {
        let (status, xml) = self.action(binding, protocol, LOOKUP).await?;
        let doc = parse(&xml)?;
        let Some(row) = self.reply(&doc, status, LOOKUP)? else {
            return Ok(None);
        };
        if field(row, "NewInternalClient")?.parse::<Ipv4Addr>() != Ok(binding.route.client)
            || field(row, "NewInternalPort")?.parse::<u16>() != Ok(binding.port)
            || field(row, "NewPortMappingDescription")? != binding.tag
            || !matches!(field(row, "NewEnabled")?, "1" | "true")
        {
            return Err(Failure::Busy);
        }
        field(row, "NewLeaseDuration")?
            .parse()
            .map(Some)
            .map_err(|_| Failure::Invalid)
    }

    pub(super) async fn renew(
        &self,
        binding: &Binding,
        protocol: Protocol,
        tx: &watch::Sender<Report>,
    ) -> Result<u32> {
        self.lookup(binding, protocol).await?;
        if tx.is_closed() {
            return Err(Failure::NoWorker);
        }
        let (status, xml) = self.action(binding, protocol, ADD).await?;
        self.reply(&parse(&xml)?, status, ADD)?;
        let seconds = self
            .lookup(binding, protocol)
            .await?
            .ok_or(Failure::Invalid)?;
        if !(30..=SECONDS).contains(&seconds) {
            // Some devices silently create permanent entries. Undo only
            // after re-reading our own marker at this exact endpoint.
            self.release(binding, protocol).await;
            return Err(Failure::Lifetime);
        }
        Ok(seconds)
    }

    pub(super) async fn release(&self, binding: &Binding, protocol: Protocol) {
        if let Ok(Some(_)) = self.lookup(binding, protocol).await {
            let _ = self.action(binding, protocol, DELETE).await;
        }
    }
}
