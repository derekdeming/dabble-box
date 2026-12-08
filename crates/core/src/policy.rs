use crate::{ContractError, invalid};
use serde::{Deserialize, Serialize};
use std::{
    net::IpAddr,
    path::{Component, Path},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub vcpus: u8,
    pub memory_mib: u32,
    pub scratch_bytes: u64,
}
impl Resources {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.vcpus == 0 || self.memory_mib == 0 || self.scratch_bytes == 0 {
            return Err(invalid(
                "resources",
                "CPU, memory, and scratch allocations must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressRule {
    pub host: String,
    pub ports: Vec<u16>,
}
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressPolicy {
    pub allow: Vec<EgressRule>,
}

impl EgressPolicy {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.allow.len() > 128 {
            return Err(invalid("egress", "at most 128 explicit host rules"));
        }
        for rule in &self.allow {
            if rule.host.is_empty()
                || rule.host.len() > 253
                || rule.host.ends_with('.')
                || rule.host.parse::<IpAddr>().is_ok()
                || !rule.host.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-')
                })
            {
                return Err(invalid(
                    "egress host",
                    "use an exact lowercase DNS name, without wildcards or IP literals",
                ));
            }
            if rule.ports.is_empty() || rule.ports.len() > 16 || rule.ports.contains(&0) {
                return Err(invalid("egress ports", "provide 1–16 nonzero ports"));
            }
        }
        Ok(())
    }
    pub fn permits(&self, host: &str, port: u16) -> bool {
        self.allow
            .iter()
            .any(|r| r.host == host && r.ports.contains(&port))
    }
}

/// Resolve DNS once, reject every non-public answer, and connect to that exact IP.
pub fn public_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_documentation()
                || ip.is_multicast()
                || ip.is_unspecified()
                || a == 0
                || a >= 240
                || (a == 100 && (64..=127).contains(&b))
                || (a == 198 && (b == 18 || b == 19))
                || (a == 192 && b == 0 && c == 0))
        }
        IpAddr::V6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return public_address(IpAddr::V4(v4));
            }
            let seg = ip.segments();
            // Only global unicast 2000::/3; exclude documentation and transition networks.
            (seg[0] & 0xe000) == 0x2000
                && !(seg[0] == 0x2001 && (seg[1] <= 0x01ff || seg[1] == 0x0db8))
                && seg[0] != 0x2002
        }
    }
}

pub fn relative_path(value: &str) -> Result<&Path, ContractError> {
    let path = Path::new(value);
    if value.is_empty()
        || value.len() > 4096
        || value.as_bytes().contains(&0)
        || value
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || !path.components().all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(invalid(
            "path",
            "expected a relative path without dot components",
        ));
    }
    Ok(path)
}
