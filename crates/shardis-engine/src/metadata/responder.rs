//! BEP 9 on an existing, extension-capable peer connection. The socket
//! owner retains the normal transfer deadlines, cancellation and framing.
use std::{
    fmt, io,
    sync::Arc,
    time::{Duration, Instant},
};

use super::{
    BLOCK, LOCAL_ID, MAX_BYTES, MAX_FRAME, MAX_MESSAGES, Value, integer, invalid, parse, prefix,
    remote_id,
};
use crate::pex;

const LIFETIME: Duration = Duration::from_secs(120);
const MAX_HEADER: usize = 1024;

/// Original info bytes shared by all connections to this torrent. Construct
/// only after parsing, matching the hash and excluding private and v2 metadata.
#[derive(Clone)]
pub(crate) struct PublicInfo(Arc<[u8]>);

impl PublicInfo {
    pub(crate) fn new(raw: &[u8]) -> Self {
        // Never allocate or advertise an invalid size, even if admission changes.
        if !(1..=MAX_BYTES).contains(&raw.len()) {
            return Self(Arc::default());
        }
        Self(Arc::from(raw))
    }
}

impl fmt::Debug for PublicInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublicInfo")
            .field("len", &self.0.len())
            .finish_non_exhaustive()
    }
}

// Remote extension ID, encoded reply and whether it carries actual data.
type Reply = (u8, Vec<u8>, bool);

// Hold just the request coordinates while a duplex upload is waiting.
// The remote id and retry quota are captured together, in wire order.
#[derive(Clone, Copy)]
pub(crate) struct MetadataRequest {
    piece: i64,
    remote: u8,
    data: bool,
}

impl MetadataRequest {
    pub(crate) fn reply(self, info: &PublicInfo) -> Reply {
        let Self {
            piece,
            remote,
            data,
        } = self;
        let size = info.0.len();
        if data
            && let Ok(index) = usize::try_from(piece)
            && index < size.div_ceil(BLOCK)
        {
            let start = index * BLOCK;
            let bytes = &info.0[start..(start + BLOCK).min(size)];
            let header = format!("d8:msg_typei1e5:piecei{piece}e10:total_sizei{size}ee");
            let mut out = Vec::with_capacity(header.len() + bytes.len());
            out.extend_from_slice(header.as_bytes());
            out.extend_from_slice(bytes);
            return (remote, out, true);
        }
        let reject = format!("d8:msg_typei2e5:piecei{piece}ee");
        (remote, reject.into_bytes(), false)
    }
}

pub(crate) struct Responder {
    info: PublicInfo,
    remote: Option<u8>,
    deadline: Instant,
    messages_left: usize,
    copies: [u8; MAX_BYTES.div_ceil(BLOCK)],
    rejects: usize,
}

impl Responder {
    // Once per connection when BEP 10 is negotiated. Later handshakes
    // change the reply ID without renewing either budget.
    pub(crate) fn new(info: &PublicInfo) -> Self {
        Self {
            info: info.clone(),
            remote: None,
            deadline: Instant::now() + LIFETIME,
            messages_left: MAX_MESSAGES,
            copies: [0; MAX_BYTES.div_ceil(BLOCK)],
            rejects: 0,
        }
    }

    pub(crate) fn handshake(&self, duplex: bool) -> String {
        self.handshake_with_pex(false, duplex)
    }

    pub(crate) fn handshake_with_pex(&self, pex: bool, duplex: bool) -> String {
        let size = self.info.0.len();
        pex::handshake_with_metadata(pex, duplex, (size != 0).then_some((LOCAL_ID, size)))
    }

    /// Input starts with the extension ID, just after the BEP 10 message
    /// byte. The reply uses the peer's ID and contains no wire framing.
    pub(crate) fn receive(&mut self, data: &[u8]) -> io::Result<Option<Reply>> {
        Ok(self.prepare(data)?.map(|request| request.reply(&self.info)))
    }

    pub(crate) fn prepare(&mut self, data: &[u8]) -> io::Result<Option<MetadataRequest>> {
        let (&id, body) = data
            .split_first()
            .ok_or_else(|| invalid("missing extension id"))?;
        if id != 0 && id != LOCAL_ID {
            return Ok(None);
        }
        // Expiring metadata must leave the regular payload connection usable.
        if self.info.0.is_empty() || self.messages_left == 0 || Instant::now() >= self.deadline {
            return Ok(None);
        }
        if data.len() >= MAX_FRAME {
            return Err(invalid("oversized extension frame"));
        }
        self.messages_left -= 1;
        if id == 0 {
            let hello = parse(body)?;
            if !matches!(hello.get(b"m"), None | Some(Value::Dict(_))) {
                return Err(invalid("invalid BEP 10 message map"));
            }
            self.remote = match remote_id(&hello, self.remote) {
                Ok(id) => Some(id),
                Err(e) if e.kind() == io::ErrorKind::Unsupported => None,
                Err(e) => return Err(e),
            };
            return Ok(None);
        }
        let Some(remote) = self.remote else {
            return Ok(None);
        };
        // DATA may include binary bytes. We only serve REQUEST and never
        // allocate a buffer based on the remote peer's size or piece fields.
        let (header, used) = prefix(&body[..body.len().min(MAX_HEADER)])?;
        if integer(&header, b"msg_type")? != 0 {
            return Ok(None);
        }
        if used != body.len() {
            return Err(invalid("trailing metadata request bytes"));
        }
        let piece = integer(&header, b"piece")?;
        // Permit one retry per block plus two bounded REJECT replies in
        // total. Repeated requests for one piece cannot drain another's quota.
        let size = self.info.0.len();
        let data = if let Ok(index) = usize::try_from(piece)
            && index < size.div_ceil(BLOCK)
            && self.copies[index] < 2
        {
            self.copies[index] += 1;
            true
        } else {
            if self.rejects >= 2 {
                return Err(invalid("excessive metadata requests"));
            }
            self.rejects += 1;
            false
        };
        Ok(Some(MetadataRequest {
            piece,
            remote,
            data,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::Info;
    use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

    fn fixture(extra: usize) -> Vec<u8> {
        // Deliberately unsorted v1 keys and an opaque field that must survive.
        let mut raw = b"d4:name1:x6:lengthi1e12:piece lengthi16384e6:pieces20:".to_vec();
        raw.extend_from_slice(&[42; 20]);
        raw.extend(format!("5:extra{extra}:").bytes());
        raw.extend((0..extra).map(|n| n as u8));
        raw.push(b'e');
        let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &raw);
        Info::parse(hash.as_ref().try_into().unwrap(), &raw).unwrap();
        raw
    }

    fn hello(id: u8) -> Vec<u8> {
        format!("\0d1:md11:ut_metadatai{id}eee").into_bytes()
    }

    fn request(piece: i64) -> Vec<u8> {
        let mut data = vec![LOCAL_ID];
        data.extend(format!("d8:msg_typei0e5:piecei{piece}ee").bytes());
        data
    }

    #[test]
    fn exact_info_bytes_are_shared_and_advertised_without_pex() -> io::Result<()> {
        let raw = fixture(2 * BLOCK);
        let info = PublicInfo::new(&raw);
        let mut server = Responder::new(&info);
        assert!(Arc::ptr_eq(&server.info.0, &info.0));
        let size = raw.len() as i64;
        let expected = format!("PublicInfo {{ len: {size}, .. }}");
        assert_eq!(format!("{info:?}"), expected);
        for duplex in [false, true] {
            let encoded = server.handshake(duplex);
            let fields = parse(encoded.as_bytes())?;
            assert_eq!(remote_id(&fields, None)?, LOCAL_ID);
            assert_eq!(integer(&fields, b"metadata_size")?, size);
            assert!(fields.get(b"m").unwrap().get(b"ut_pex").is_none());
            assert_eq!(
                fields.get(b"reqq").and_then(Value::int),
                duplex.then_some(pex::UPLOAD_REQUESTS as i64)
            );
        }
        // libtorrent advertises 2 while our fetcher advertises 1.
        assert!(server.receive(&hello(2))?.is_none());
        let mut received = vec![0; raw.len()];
        for (i, chunk) in received.chunks_mut(BLOCK).enumerate().rev() {
            let (id, body, data) = server.receive(&request(i as i64))?.unwrap();
            assert!(data);
            assert_eq!(id, 2);
            let (header, end) = prefix(&body)?;
            assert_eq!(integer(&header, b"msg_type")?, 1);
            assert_eq!(integer(&header, b"piece")?, i as i64);
            assert_eq!(integer(&header, b"total_size")?, size);
            chunk.copy_from_slice(&body[end..]);
        }
        assert!(received == raw);
        Ok(())
    }

    #[test]
    fn renegotiation_keeps_counters_and_zero_disables_replies() -> io::Result<()> {
        let mut server = Responder::new(&PublicInfo::new(&fixture(0)));
        let get = request(0);
        let deadline = server.deadline;
        assert!(server.receive(&get)?.is_none());
        assert!(server.receive(&hello(2))?.is_none());
        assert!(server.receive(b"\0d4:reqqi8ee")?.is_none());
        assert!(server.receive(b"\0d1:md6:ut_pexi3eee")?.is_none());
        assert!(server.receive(b"\x02not our ID")?.is_none());
        let (id, first, _) = server.receive(&get)?.unwrap();
        assert_eq!(id, 2);
        assert!(server.receive(&hello(0))?.is_none());
        assert!(server.receive(b"\0de")?.is_none());
        assert!(server.receive(&get)?.is_none());
        assert!(server.receive(&hello(255))?.is_none());
        assert_eq!(server.receive(&get)?, Some((255, first, true)));
        assert!(server.receive(&hello(LOCAL_ID))?.is_none());
        let reject = b"d8:msg_typei2e5:piecei0ee".to_vec();
        assert_eq!(server.receive(&get)?, Some((LOCAL_ID, reject, false)));
        assert_eq!(server.deadline, deadline);
        Ok(())
    }

    #[test]
    fn unrelated_messages_and_remote_sizes_cannot_trigger_data() -> io::Result<()> {
        let mut server = Responder::new(&PublicInfo::new(&fixture(0)));
        assert!(server.receive(&hello(7))?.is_none());
        let mut data = b"\x01d8:msg_typei1e5:piecei0ee".to_vec();
        data.resize(BLOCK + data.len(), 42);
        assert!(server.receive(&data)?.is_none());
        assert!(server.receive(b"\x01d8:msg_typei2e5:piecei0ee")?.is_none());
        assert!(server.receive(b"\x01d8:msg_typei99ee")?.is_none());
        let mut oversized = vec![99; MAX_FRAME];
        assert!(server.receive(&oversized)?.is_none());
        oversized[0] = LOCAL_ID;
        assert!(server.receive(&oversized).is_err());
        assert!(server.receive(b"\x01d8:msg_typei0ee").is_err());
        assert!(server.receive(b"\x01d8:msg_typei0e5:piecei0eeX").is_err());
        assert!(server.receive(b"\0d1:mi2ee").is_err());
        assert!(server.receive(b"\0d1:md11:ut_metadatai256eee").is_err());
        assert!(server.receive(b"\0d1:md11:ut_metadatai-1eee").is_err());
        assert_eq!(server.copies[0], 0);
        assert_eq!(server.rejects, 0);
        // Ignore the peer's total_size, even on a well-formed REQUEST.
        assert!(server.receive(&hello(7))?.is_none());
        let get = b"\x01d8:msg_typei0e5:piecei0e10:total_sizei9223372036854775807ee";
        let (_, reply, _) = server.receive(get)?.unwrap();
        let (header, end) = prefix(&reply)?;
        let expected = fixture(0);
        assert_eq!(integer(&header, b"total_size")?, expected.len() as i64);
        assert_eq!(&reply[end..], expected);
        Ok(())
    }

    #[test]
    fn no_wraparound_and_only_two_rejections_per_connection() -> io::Result<()> {
        let mut server = Responder::new(&PublicInfo::new(&fixture(0)));
        assert!(server.receive(&hello(9))?.is_none());
        for index in [-1, i64::MAX] {
            let reject = format!("d8:msg_typei2e5:piecei{index}ee").into_bytes();
            assert_eq!(server.receive(&request(index))?, Some((9, reject, false)));
        }
        assert!(server.receive(&hello(10))?.is_none());
        assert!(server.receive(&request(0))?.is_some());
        assert!(server.receive(&request(1)).is_err());
        Ok(())
    }

    #[test]
    fn final_full_block_fits_and_invalid_sizes_stay_disabled() -> io::Result<()> {
        let overhead = fixture(0).len() - 1 + MAX_BYTES.to_string().len();
        let raw = fixture(MAX_BYTES - overhead);
        assert_eq!(raw.len(), MAX_BYTES);
        let mut server = Responder::new(&PublicInfo::new(&raw));
        assert!(server.receive(&hello(LOCAL_ID))?.is_none());
        let last = (MAX_BYTES / BLOCK - 1) as i64;
        let (_, reply, _) = server.receive(&request(last))?.unwrap();
        let (_, end) = prefix(&reply)?;
        assert_eq!(reply[end..], raw[MAX_BYTES - BLOCK..]);
        for bytes in [vec![], vec![0; MAX_BYTES + 1]] {
            let mut disabled = Responder::new(&PublicInfo::new(&bytes));
            assert_eq!(disabled.handshake(true), pex::handshake(false, true));
            assert!(disabled.receive(&hello(1))?.is_none());
            assert!(disabled.receive(&request(0))?.is_none());
        }
        Ok(())
    }

    #[test]
    fn expiry_and_message_budget_end_only_the_metadata_exchange() -> io::Result<()> {
        let info = PublicInfo::new(&fixture(0));
        let mut expired = Responder::new(&info);
        assert!(expired.receive(&hello(1))?.is_none());
        expired.deadline = Instant::now();
        assert!(expired.receive(&hello(2))?.is_none());
        assert!(expired.receive(&request(0))?.is_none());
        let mut busy = Responder::new(&info);
        busy.messages_left = 1;
        assert!(busy.receive(&hello(1))?.is_none());
        assert!(busy.receive(&request(0))?.is_none());
        assert!(busy.receive(&hello(2))?.is_none());
        Ok(())
    }
}
