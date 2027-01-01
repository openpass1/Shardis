use std::net::{IpAddr, Ipv4Addr, UdpSocket};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Route {
    pub(super) router: Ipv4Addr,
    pub(super) client: Ipv4Addr,
}

impl Route {
    pub(super) fn current() -> Option<Self> {
        let router = gateway().filter(Ipv4Addr::is_private)?;
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
        // UDP connect selects a source address without sending a datagram.
        socket.connect((router, 5351)).ok()?;
        let IpAddr::V4(client) = socket.local_addr().ok()?.ip() else {
            return None;
        };
        (client.is_private() && client != router).then_some(Self { client, router })
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn gateway() -> Option<Ipv4Addr> {
    use windows_sys::Win32::NetworkManagement::IpHelper::{
        GetBestRoute, MIB_IPFORWARDROW, MIB_IPROUTE_TYPE_DIRECT,
    };
    fn best(destination: u32) -> Option<MIB_IPFORWARDROW> {
        let mut row = MIB_IPFORWARDROW::default();
        // SAFETY: GetBestRoute initializes the caller-owned row on success
        // and keeps no pointer. This is a local routing table lookup only.
        (unsafe { GetBestRoute(destination, 0, &mut row) } == 0).then_some(row)
    }
    // A public destination selects the effective default route, including
    // interface metrics. Reject split routes and gateways behind other hops.
    let default = best(u32::from_ne_bytes([1, 1, 1, 1]))?;
    if default.dwForwardMask != 0 || default.dwForwardDest != 0 {
        return None;
    }
    let direct = best(default.dwForwardNextHop)?;
    // SAFETY: ForwardType is the typed view of the initialized type DWORD.
    let kind = unsafe { direct.Anonymous1.ForwardType };
    (kind == MIB_IPROUTE_TYPE_DIRECT && direct.dwForwardIfIndex == default.dwForwardIfIndex)
        .then(|| Ipv4Addr::from(default.dwForwardNextHop.to_ne_bytes()))
}

#[cfg(target_os = "linux")]
fn gateway() -> Option<Ipv4Addr> {
    linux_gateway(&std::fs::read_to_string("/proc/net/route").ok()?)
}

#[cfg(any(test, target_os = "linux"))]
pub(super) fn linux_gateway(table: &str) -> Option<Ipv4Addr> {
    let rows = table.lines().filter_map(|line| {
        let mut f = line.split_whitespace();
        let interface = f.next()?;
        let dest = u32::from_str_radix(f.next()?, 16).ok()?;
        let router = u32::from_str_radix(f.next()?, 16).ok()?;
        let flags = u32::from_str_radix(f.next()?, 16).ok()?;
        let metric = f.nth(2)?.parse::<u32>().ok()?;
        let mask = u32::from_str_radix(f.next()?, 16).ok()?;
        (flags & 1 != 0).then_some((interface, dest, router, flags, metric, mask))
    });
    let (interface, _, router, flags, _, _) = rows
        .clone()
        .filter(|&(_, dest, _, _, _, mask)| dest == 0 && mask == 0)
        .min_by_key(|row| row.4)?;
    if flags & 2 == 0 {
        return None;
    }
    rows.filter(|&(_, dest, _, _, _, mask)| router & mask == dest)
        .min_by_key(|row| (row.5.count_zeros(), row.4))
        .filter(|row| row.0 == interface && row.3 & 2 == 0)
        .map(|_| Ipv4Addr::from(router.to_ne_bytes()))
}

#[cfg(not(any(windows, target_os = "linux")))]
fn gateway() -> Option<Ipv4Addr> {
    None
}
