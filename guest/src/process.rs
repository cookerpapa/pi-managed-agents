use crate::{Control, LIMIT, bad, check};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    os::{
        fd::OwnedFd,
        unix::{net::UnixStream, process::CommandExt},
    },
    path::Path,
    process::{Command, ExitStatus, Stdio},
    time::Duration,
};
const IMAGE_SRC: &str = include_str!("image.mjs");

fn launch(mut cmd: Command, cap: usize, c: &Control) -> io::Result<(ExitStatus, Vec<u8>, bool)> {
    check(c)?;
    let (mut rx, tx) = UnixStream::pair()?;
    rx.set_read_timeout(Some(Duration::from_millis(10)))?;
    let mut child = cmd
        .process_group(0)
        .stdout(Stdio::from(OwnedFd::from(tx.try_clone()?)))
        .stderr(Stdio::from(OwnedFd::from(tx)))
        .spawn()?;
    drop(cmd);
    let mut bytes = Vec::new();
    let mut cut = false;
    let outcome: io::Result<ExitStatus> = (|| {
        let mut buf = [0u8; 16 * 1024];
        loop {
            check(c)?;
            match rx.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if bytes.len() + n > cap {
                        let excess = bytes.len() + n - cap;
                        bytes.drain(..excess);
                        cut = true
                    }
                    bytes.extend_from_slice(&buf[..n]);
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut
                            | io::ErrorKind::WouldBlock
                            | io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            check(c)?;
            std::thread::sleep(Duration::from_millis(1));
        }
    })();
    if outcome.is_err() {
        // Child is not yet reaped. Its PID is the process group created by process_group(0).
        unsafe {
            libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL);
        }
        let _ = child.wait();
    }
    if outcome.is_err() && cap == LIMIT && std::time::Instant::now() >= c.deadline {
        return Err(bad(&format!(
            "{}\nCommand timed out. Partial effects may remain.",
            tail(&bytes, cut)
        )));
    }
    outcome.map(|status| (status, bytes, cut))
}

fn tail(data: &[u8], cut: bool) -> String {
    let mut start = 0;
    if cut {
        while start < data.len() && data[start] & 0xc0 == 0x80 {
            start += 1;
        }
    }
    let mut s = String::from_utf8_lossy(&data[start..]).into_owned();
    if let Some((idx, _)) = s.match_indices('\n').rev().nth(1999) {
        s.drain(..idx + 1);
    }
    if s.len() > LIMIT {
        let mut p = s.len() - LIMIT;
        while !s.is_char_boundary(p) {
            p += 1
        }
        s.drain(..p);
    }
    if cut {
        s.push_str("\n[Output truncated]");
    }
    s
}

pub fn bash(cwd: &Path, script: &str, c: &Control) -> io::Result<Value> {
    let mut cmd = Command::new("/bin/bash");
    cmd.current_dir(cwd)
        .args(["--noprofile", "--norc", "-c", script])
        .stdin(Stdio::null());
    let (status, buf, cut) = launch(cmd, LIMIT, c)?;
    let mut text = tail(&buf, cut);
    if !status.success() {
        text.push_str(&format!(
            "\nExit {}",
            status
                .code()
                .map_or_else(|| "signal".to_string(), |n| n.to_string())
        ));
    }
    if text.is_empty() {
        text.push_str("(no output)")
    }
    Ok(json!({"text":text,"isError":!status.success()}))
}

pub fn image(file: File, len: u64, limits: &Value, c: &Control) -> io::Result<Value> {
    let mut cmd = Command::new("/usr/bin/node");
    cmd.args([
        "--input-type=module",
        "-e",
        IMAGE_SRC,
        &len.to_string(),
        &limits.to_string(),
    ])
    .stdin(file);
    let (status, buf, cut) = launch(cmd, 6 * 1024 * 1024, c)?;
    if !status.success() || cut {
        return Err(bad("Unable to decode image within model limits"));
    }
    Ok(serde_json::from_slice(&buf)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn output_cap() {
        let mut v = vec![0x80];
        v.extend_from_slice("正常".as_bytes());
        assert_eq!(tail(&v, true), "正常\n[Output truncated]");
        let text = "x\n".repeat(2500) + "end";
        let res = tail(text.as_bytes(), false);
        assert_eq!(res.split('\n').count(), 2000);
        assert!(res.ends_with("end"));
    }
}
