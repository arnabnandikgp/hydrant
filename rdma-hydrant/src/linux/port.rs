use std::{
    fs, io,
    net::{IpAddr, Ipv6Addr},
    path::Path,
    str::FromStr,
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

struct Listed {
    device: String,
    number: u8,
    index: u32,
    gid: Ipv6Addr,
}

impl Listed {
    fn into_port(self) -> io::Result<Port> {
        let gid_index = u8::try_from(self.index).map_err(|_| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "the GID {} is at index {}, past what an address handle can name",
                    self.gid, self.index
                ),
            )
        })?;
        Ok(Port {
            device: self.device,
            number: self.number,
            gid_index,
            gid: self.gid,
        })
    }
}

enum Wanted {
    Exactly(Ipv6Addr),
    AnyIpv4,
}

impl Wanted {
    fn of(address: IpAddr) -> Self {
        match address.to_canonical() {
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
            .find(|listed| wanted.admits(listed.gid))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no active RoCE v2 port carries {address}"),
                )
            })?
            .into_port()
    }

    fn all_roce_v2() -> io::Result<Vec<Listed>> {
        let mut found = Vec::new();
        for device in sorted_names(Path::new(DEVICES))? {
            let ports = Path::new(DEVICES).join(&device).join(PORTS);
            for number in sorted_numbers::<u8>(&ports)? {
                let port = ports.join(number.to_string());
                if is_active(&port) {
                    found.extend(roce_v2_gids(&port).map(|(index, gid)| Listed {
                        device: device.clone(),
                        number,
                        index,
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

fn roce_v2_gids(port: &Path) -> impl Iterator<Item = (u32, Ipv6Addr)> {
    let (gids, types) = (port.join(GIDS), port.join(GID_TYPES));
    sorted_numbers::<u32>(&gids)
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

fn sorted_numbers<N: FromStr + Ord>(dir: &Path) -> io::Result<Vec<N>> {
    let mut numbers = sorted_names(dir)?
        .iter()
        .filter_map(|name| name.parse().ok())
        .collect::<Vec<N>>();
    numbers.sort_unstable();
    Ok(numbers)
}

#[cfg(test)]
mod tests {
    use {super::*, std::net::Ipv4Addr};

    const HOST: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);
    const OTHER_HOST: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 2);
    const LINK_LOCAL: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
    const LAST_NAMEABLE_INDEX: u32 = u8::MAX as u32;

    fn listed(index: u32) -> Listed {
        Listed {
            device: String::new(),
            number: 1,
            index,
            gid: HOST.to_ipv6_mapped(),
        }
    }

    #[test]
    fn an_ipv4_address_wants_exactly_its_mapped_gid() {
        let wanted = Wanted::of(IpAddr::V4(HOST));

        assert!(wanted.admits(HOST.to_ipv6_mapped()));
        assert!(!wanted.admits(OTHER_HOST.to_ipv6_mapped()));
        assert!(!wanted.admits(LINK_LOCAL));
    }

    #[test]
    fn a_mapped_ipv6_address_wants_what_its_ipv4_address_does() {
        let wanted = Wanted::of(IpAddr::V6(HOST.to_ipv6_mapped()));

        assert!(wanted.admits(HOST.to_ipv6_mapped()));
        assert!(!wanted.admits(OTHER_HOST.to_ipv6_mapped()));
    }

    #[test]
    fn an_ipv6_address_wants_exactly_its_gid() {
        let wanted = Wanted::of(IpAddr::V6(LINK_LOCAL));

        assert!(wanted.admits(LINK_LOCAL));
        assert!(!wanted.admits(HOST.to_ipv6_mapped()));
    }

    #[test]
    fn every_loopback_address_wants_any_ipv4_gid() {
        let loopbacks = [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
        ];
        for loopback in loopbacks {
            let wanted = Wanted::of(loopback);

            assert!(wanted.admits(HOST.to_ipv6_mapped()), "{loopback}");
            assert!(!wanted.admits(LINK_LOCAL), "{loopback}");
        }
    }

    #[test]
    fn a_gid_an_address_handle_can_name_becomes_a_port() {
        let port = listed(LAST_NAMEABLE_INDEX).into_port().unwrap();

        assert_eq!(port.gid_index, u8::MAX);
    }

    #[test]
    fn a_gid_past_what_an_address_handle_can_name_is_refused() {
        let refused = listed(LAST_NAMEABLE_INDEX + 1).into_port();

        assert_eq!(refused.err().unwrap().kind(), io::ErrorKind::Unsupported);
    }
}
