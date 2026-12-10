use std::{
    fs, io,
    net::{IpAddr, Ipv6Addr},
    path::Path,
};

const DEVICES: &str = "/sys/class/infiniband";
const PORTS: &str = "ports";
const STATE: &str = "state";
const GIDS: &str = "gids";
const GID_TYPES: &str = "gid_attrs/types";
const ACTIVE: &str = "ACTIVE";
const ROCE_V2: &str = "RoCE v2";

pub(super) struct Port {
    pub(super) device: String,
    pub(super) number: u8,
    pub(super) gid_index: u8,
    pub(super) gid: Ipv6Addr,
}

enum Wanted {
    Exactly(Ipv6Addr),
    AnyIpv4,
}

impl Wanted {
    fn of(address: IpAddr) -> Self {
        match address {
            IpAddr::V4(v4) if v4.is_loopback() => Self::AnyIpv4,
            IpAddr::V6(v6) if v6.is_loopback() => Self::AnyIpv4,
            IpAddr::V4(v4) => Self::Exactly(v4.to_ipv6_mapped()),
            IpAddr::V6(v6) => Self::Exactly(v6),
        }
    }

    fn admits(&self, gid: Ipv6Addr) -> bool {
        match self {
            Self::Exactly(wanted) => gid == *wanted,
            Self::AnyIpv4 => gid.to_ipv4_mapped().is_some(),
        }
    }
}

impl Port {
    pub(super) fn carrying(address: IpAddr) -> io::Result<Self> {
        let wanted = Wanted::of(address);
        Self::all_roce_v2()?
            .into_iter()
            .find(|port| wanted.admits(port.gid))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no active RoCE v2 port carries {address}"),
                )
            })
    }

    fn all_roce_v2() -> io::Result<Vec<Self>> {
        let mut found = Vec::new();
        for device in sorted_names(Path::new(DEVICES))? {
            let ports = Path::new(DEVICES).join(&device).join(PORTS);
            for number in sorted_numbers(&ports)? {
                let port = ports.join(number.to_string());
                if is_active(&port) {
                    found.extend(roce_v2_gids(&port).map(|(gid_index, gid)| Self {
                        device: device.clone(),
                        number,
                        gid_index,
                        gid,
                    }));
                }
            }
        }
        Ok(found)
    }
}

fn is_active(port: &Path) -> bool {
    fs::read_to_string(port.join(STATE)).is_ok_and(|state| state.trim_end().ends_with(ACTIVE))
}

fn roce_v2_gids(port: &Path) -> impl Iterator<Item = (u8, Ipv6Addr)> {
    let (gids, types) = (port.join(GIDS), port.join(GID_TYPES));
    sorted_numbers(&gids)
        .unwrap_or_default()
        .into_iter()
        .filter_map(move |index| {
            let roce_v2 = read_trimmed(&types.join(index.to_string()))? == ROCE_V2;
            let gid: Ipv6Addr = read_trimmed(&gids.join(index.to_string()))?.parse().ok()?;
            (roce_v2 && !gid.is_unspecified()).then_some((index, gid))
        })
}

fn read_trimmed(path: &Path) -> Option<String> {
    fs::read_to_string(path)
        .ok()
        .map(|text| text.trim_end().to_owned())
}

fn sorted_names(dir: &Path) -> io::Result<Vec<String>> {
    let mut names = fs::read_dir(dir)?
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .collect::<Vec<_>>();
    names.sort();
    Ok(names)
}

fn sorted_numbers(dir: &Path) -> io::Result<Vec<u8>> {
    let mut numbers = sorted_names(dir)?
        .iter()
        .filter_map(|name| name.parse().ok())
        .collect::<Vec<u8>>();
    numbers.sort_unstable();
    Ok(numbers)
}
