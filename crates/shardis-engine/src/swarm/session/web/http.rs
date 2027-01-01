//! HTTP byte ranges are relative to individual files. Never trust a server's
//! sizes, file names, redirects, content codings or error text.

use std::{
    io,
    net::SocketAddr,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use reqwest::{Client, StatusCode, header};
use url::Url;

use crate::{
    metainfo::Info,
    network::{Scope, http::Pinned},
    pieces::{BLOCK_SIZE, Block},
    wire::invalid,
};

const MAX_RANGES: usize = 32;

struct File {
    start: u64,
    end: u64,
    path: Option<Vec<String>>,
}

pub(super) struct Files {
    pub(super) count: usize,
    piece_size: u64,
    root: Option<String>,
    entries: Vec<File>,
}

impl Files {
    pub(super) fn new(info: &Info) -> Self {
        let mut start = 0;
        let entries = info
            .files()
            .iter()
            .filter(|file| file.len != 0)
            .map(|file| {
                let end = start + file.len;
                let entry = File {
                    start,
                    end,
                    path: (!file.padding).then(|| file.path.clone()),
                };
                start = end;
                entry
            })
            .collect();
        let piece_size = u64::from(info.piece_size());
        Self {
            count: info.length().div_ceil(piece_size) as usize,
            piece_size,
            root: info.is_multi().then(|| info.name().to_owned()),
            entries,
        }
    }

    fn target(&self, base: &Url, path: &[String]) -> io::Result<Url> {
        let mut url = base.clone();
        if self.root.is_some() || url.path().ends_with('/') {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| invalid("invalid web seed path"))?;
            segments.pop_if_empty();
            if let Some(root) = &self.root {
                segments.push(root);
            }
            // Each verified component is a literal segment. In particular,
            // encoded separators and query characters cannot alter the base.
            segments.extend(path);
        }
        if url.as_str().len() > 8192 {
            return Err(invalid("web seed path too long"));
        }
        Ok(url)
    }
}

pub(super) struct Seed {
    pub(super) address: SocketAddr,
    url: Url,
    client: Client,
}

fn transport(error: reqwest::Error) -> io::Error {
    if error.is_timeout() {
        io::ErrorKind::TimedOut.into()
    } else {
        io::Error::other("web seed transport failed")
    }
}

impl Seed {
    pub(super) fn new(
        url: Url,
        scope: Scope,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> io::Result<Self> {
        let host = url.host_str().ok_or_else(|| invalid("missing web host"))?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| invalid("missing web port"))?;
        let budget = timeout.min(Duration::from_secs(2));
        let peers = scope.resolve_with_stop(host, port, budget, stop)?;
        let address = *peers.first().ok_or(io::ErrorKind::AddrNotAvailable)?;
        scope.check(address)?;
        let pins = Arc::new(Pinned {
            name: host.to_owned(),
            addresses: vec![address],
        });
        let client = pins.client(Client::builder(), timeout).map_err(transport)?;
        Ok(Self {
            address,
            url,
            client,
        })
    }

    pub(super) async fn block(&self, files: &Files, block: Block) -> io::Result<Vec<u8>> {
        if block.len == 0 || block.len > BLOCK_SIZE || block.index as usize >= files.count {
            return Err(invalid("invalid web seed block"));
        }
        let offset = u64::from(block.index) * files.piece_size + u64::from(block.begin);
        let end = offset + u64::from(block.len);
        let first = files.entries.partition_point(|file| file.end <= offset);
        let mut bytes = vec![0; block.len as usize];
        let mut cursor = offset;
        for file in files.entries[first..].iter().take(MAX_RANGES) {
            let next = file.end.min(end);
            if let Some(path) = &file.path {
                let url = files.target(&self.url, path)?;
                let dst = &mut bytes[(cursor - offset) as usize..(next - offset) as usize];
                self.range(url, file.end - file.start, cursor - file.start, dst)
                    .await?;
            }
            // Padding and v2 alignment gaps remain virtual zeroes.
            cursor = next;
            if cursor == end {
                return Ok(bytes);
            }
        }
        Err(invalid("unsupported web seed span"))
    }

    async fn range(&self, url: Url, total: u64, start: u64, dst: &mut [u8]) -> io::Result<()> {
        let end = start + dst.len() as u64 - 1;
        let mut response = self
            .client
            .get(url)
            .header(header::RANGE, format!("bytes={start}-{end}"))
            .header(header::ACCEPT_ENCODING, "identity")
            .send()
            .await
            .map_err(transport)?;
        if response.remote_addr() != Some(self.address)
            || response.headers().contains_key(header::CONTENT_ENCODING)
            || response
                .content_length()
                .is_some_and(|n| n != dst.len() as u64)
        {
            return Err(invalid("unexpected web seed response"));
        }
        let ranges = response.headers().get_all(header::CONTENT_RANGE);
        match response.status() {
            StatusCode::PARTIAL_CONTENT => {
                let expected = format!("bytes {start}-{end}/{total}");
                if !ranges
                    .iter()
                    .map(|h| h.as_bytes())
                    .eq([expected.as_bytes()])
                {
                    return Err(invalid("unexpected web seed content range"));
                }
            }
            // A server may ignore Range for a request spanning the entire file.
            StatusCode::OK
                if start == 0 && dst.len() as u64 == total && ranges.iter().next().is_none() => {}
            _ => return Err(invalid("web seed refused byte range")),
        }
        let mut written = 0;
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            if chunk.len() > dst.len() - written {
                return Err(invalid("oversized web seed response"));
            }
            dst[written..written + chunk.len()].copy_from_slice(&chunk);
            written += chunk.len();
        }
        if written != dst.len() {
            return Err(invalid("short web seed response"));
        }
        Ok(())
    }
}
