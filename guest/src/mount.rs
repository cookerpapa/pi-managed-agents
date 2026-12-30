use crate::{bad, field};
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

fn ipv6_allowed(flags: u32, address: [u8; 16]) -> bool {
    flags & (libc::IFF_LOOPBACK as u32) != 0 || address[..2] == [0xfe, 0x80]
}

fn check_network() -> io::Result<()> {
    // SAFETY: getifaddrs supplies a linked list valid until freeifaddrs. Only read
    // non-null addresses whose family identifies a sockaddr_in6, and always free it.
    unsafe {
        let mut head = std::ptr::null_mut();
        if libc::getifaddrs(&mut head) != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut current = head;
        let mut result = Ok(());
        while let Some(item) = current.as_ref() {
            if !item.ifa_addr.is_null()
                && (*item.ifa_addr).sa_family as i32 == libc::AF_INET6
                && !ipv6_allowed(
                    item.ifa_flags,
                    (*item.ifa_addr.cast::<libc::sockaddr_in6>())
                        .sin6_addr
                        .s6_addr,
                )
            {
                result = Err(bad("Unexpected IPv6 network"));
                break;
            }
            current = item.ifa_next;
        }
        libc::freeifaddrs(head);
        result
    }
}

fn uuid(s: &str) -> bool {
    s.len() == 36
        && s.as_bytes().iter().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        })
}

fn marker(path: &Path) -> io::Result<String> {
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(bad("Invalid marker"));
    }
    let mut s = String::new();
    file.take(37).read_to_string(&mut s)?;
    if !uuid(&s) {
        return Err(bad("Invalid value"));
    }
    Ok(s)
}

pub fn probe(request: &Value) -> io::Result<Value> {
    let name = field(request, "name")?;
    let skills = request["skills"]
        .as_bool()
        .ok_or_else(|| bad("Missing skills flag"))?;
    if !name.strip_prefix(".pma-check-").is_some_and(uuid) {
        return Err(bad("Invalid probe"));
    }
    check_network()?;
    proof(
        &Path::new("/workspace").join(name),
        skills.then(|| Path::new("/skills").join(name)).as_deref(),
    )
}

fn proof(path: &Path, skills: Option<&Path>) -> io::Result<Value> {
    let workspace = marker(path)?;
    let skills = if let Some(path) = skills {
        let value = marker(path)?;
        match OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        {
            Err(e) if e.raw_os_error() == Some(libc::EROFS) => Some(value),
            _ => return Err(bad("Cannot confirm read-only skills")),
        }
    } else {
        None
    };
    Ok(json!({"workspace": workspace, "skills": skills}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;
    #[test]
    fn policy() {
        for ip in ["2001:db8::1", "fd12:3456::1", "::1"] {
            assert!(!ipv6_allowed(0, ip.parse::<Ipv6Addr>().unwrap().octets()));
        }
        assert!(ipv6_allowed(
            libc::IFF_LOOPBACK as u32,
            Ipv6Addr::LOCALHOST.octets()
        ));
        assert!(ipv6_allowed(
            0,
            "fe80::1".parse::<Ipv6Addr>().unwrap().octets()
        ));
    }
    #[test]
    fn paths() {
        assert!(uuid("b1a3b735-302c-4b7f-b04e-b51c52c8adfe"));
        assert!(probe(&json!({"name":".pma-check-../x", "skills":true})).is_err());
        assert!(probe(&json!({"name":".pma-check-b1a3b735-302c-4b7f-b04e-b51c52c8adfe"})).is_err());
    }

    #[test]
    fn requires_regular_markers_and_a_read_only_skills_mount() -> io::Result<()> {
        use std::{fs, os::unix::fs::symlink};
        let value = "b1a3b735-302c-4b7f-b04e-b51c52c8adfe";
        let dir = std::env::temp_dir().join(format!("pma-probe-{}", std::process::id()));
        fs::create_dir(&dir)?;
        let file = dir.join("file");
        fs::write(&file, value)?;
        assert_eq!(
            proof(&file, None)?,
            json!({"workspace": value,"skills":null})
        );
        assert!(proof(&file, Some(&file)).is_err());
        assert!(marker(&dir).is_err());
        symlink(&file, dir.join("link"))?;
        assert!(marker(&dir.join("link")).is_err());
        fs::write(&file, format!("{value}x"))?;
        assert!(marker(&file).is_err());
        fs::remove_dir_all(dir)
    }
}
