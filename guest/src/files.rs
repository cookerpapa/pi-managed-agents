use crate::{Control, LIMIT, bad, check, field, ok};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};

const MAX_TEXT: u64 = 2 * 1024 * 1024;
const MAX_IMAGE: u64 = 32 * 1024 * 1024;

#[derive(Default)]
pub struct Paths(Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>);
impl Paths {
    fn acquire(&self, key: &Path) -> Arc<Mutex<()>> {
        let mut map = self.0.lock().unwrap();
        if let Some(found) = map.get(key).and_then(Weak::upgrade) {
            return found;
        }
        map.retain(|_, x| x.strong_count() > 0);
        let gate = Arc::new(Mutex::new(()));
        map.insert(key.to_owned(), Arc::downgrade(&gate));
        gate
    }
}

fn target(path: &Path, create: bool) -> io::Result<PathBuf> {
    match fs::canonicalize(path) {
        Ok(p) => Ok(p),
        Err(e) if e.kind() == io::ErrorKind::NotFound && create => {
            let parent = path
                .parent()
                .ok_or_else(|| bad("Missing parent directory"))?;
            fs::create_dir_all(parent)?;
            // A newly created file must have the same key as its later realpath.
            let candidate = parent
                .canonicalize()?
                .join(path.file_name().ok_or_else(|| bad("Missing file name"))?);
            match fs::symlink_metadata(&candidate) {
                Ok(_) => fs::canonicalize(candidate),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(candidate),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e),
    }
}

fn open(path: &Path) -> io::Result<(File, u64)> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)?;
    let meta = f.metadata()?;
    if !meta.is_file() {
        return Err(bad("Expected a regular file"));
    }
    Ok((f, meta.len()))
}

fn load(mut f: File, len: u64) -> io::Result<String> {
    if len > MAX_TEXT {
        return Err(bad("Expected a regular text file up to 2 MiB"));
    }
    let mut data = String::with_capacity(len as usize);
    (&mut f).take(len + 1).read_to_string(&mut data)?;
    if data.len() as u64 != len {
        return Err(bad("File size changed while reading"));
    }
    if data.contains('\0') {
        return Err(bad("Unsupported binary file"));
    }
    Ok(data)
}

fn read(path: &Path, args: &Value, limits: &Value, c: &Control) -> io::Result<Value> {
    let (mut f, len) = open(path)?;
    if !limits.is_null() {
        if len > MAX_IMAGE {
            return Err(bad("Expected a regular file up to 32 MiB"));
        }
        // Filter by signature here. Pi checks the actual type, dimensions and model limits.
        let mut header = [0u8; 30];
        let h = &mut header[..len.min(30) as usize];
        f.read_exact(h)?;
        f.rewind()?;
        if h.starts_with(b"\x89PNG\r\n\x1a\n")
            || h.starts_with(b"\xff\xd8\xff")
            || h.starts_with(b"GIF87a")
            || h.starts_with(b"GIF89a")
            || (h.starts_with(b"BM") && h.len() >= 26 && h[..26].contains(&0))
            || (h.starts_with(b"RIFF") && h.get(8..12) == Some(b"WEBP"))
        {
            return crate::process::image(f, len, limits, c);
        }
    }
    let s = load(f, len)?;
    let skip = args["offset"].as_u64().unwrap_or(1).saturating_sub(1) as usize;
    let take = args["limit"].as_u64().unwrap_or(2000) as usize;
    let mut lines = s.split('\n').skip(skip).take(take).peekable();
    if lines.peek().is_none() {
        return Err(bad("Offset past end of file"));
    }
    let mut text = String::new();
    for (k, line) in lines.enumerate() {
        if k > 0 {
            text.push('\n')
        }
        text.push_str(line.strip_suffix('\r').unwrap_or(line));
        if text.len() > LIMIT {
            break;
        }
    }
    Ok(ok(&text))
}

fn update(text: &mut String, a: &Value) -> io::Result<()> {
    let old = field(a, "oldText")?;
    let replacement = field(a, "newText")?;
    let missing = || bad("oldText must match exactly once");
    let first = old.chars().next().ok_or_else(missing)?;
    let pos = text.find(old).ok_or_else(missing)?;
    if text[pos + first.len_utf8()..].contains(old) {
        return Err(missing());
    }
    text.replace_range(pos..pos + old.len(), replacement);
    Ok(())
}

fn publish(path: &Path, s: &str, c: &Control) -> io::Result<Value> {
    let mode = match fs::symlink_metadata(path) {
        Ok(info) if info.is_file() => info.permissions().mode() & 0o777,
        Ok(_) => return Err(bad("Not a regular file")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => 0o644,
        Err(e) => return Err(e),
    };
    let mut random = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut random)?;
    let tmp = path.with_file_name(format!(".pma-{:032x}", u128::from_ne_bytes(random)));
    check(c)?;
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(mode)
        .open(&tmp)?;
    let result = (|| {
        f.write_all(s.as_bytes())?;
        f.sync_all()?;
        drop(f);
        check(c)?;
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result?;
    Ok(ok(&format!("Wrote {} bytes.", s.len())))
}

pub fn run(req: &Value, c: &Control, paths: &Paths) -> io::Result<Value> {
    check(c)?;
    let cwd = Path::new(field(req, "cwd")?);
    if !cwd.is_absolute() || !cwd.join(".").is_dir() {
        return Ok(json!({
            "text": crate::bounded(&format!("Working directory unavailable: {}. Choose an existing directory before continuing.",cwd.display())),
            "isError": true, "cwdUnavailable": true
        }));
    }
    let command = &req["command"];
    let name = field(command, "name")?;
    let a = &command["arguments"];
    if name == "bash" {
        return crate::process::bash(cwd, field(a, "command")?, c);
    }
    let path = cwd.join(field(a, "path")?);
    if name == "read" {
        return read(&path, a, &command["imageLimits"], c);
    }
    if !matches!(name, "edit" | "write") {
        return Err(bad("Unsupported tool"));
    }
    let p = target(&path, name == "write")?;
    // Lock the destination name, since rename replaces the inode. Never lock a
    // mount for the duration of a Bash command or while returning a reply.
    let gate = paths.acquire(&p);
    let _lock = gate.lock().unwrap();
    check(c)?;
    if name == "edit" {
        let (f, len) = open(&p)?;
        let mut s = load(f, len)?;
        update(&mut s, a)?;
        publish(&p, &s, c)
    } else {
        publish(&p, field(a, "content")?, c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unique_edit_including_overlaps() {
        let mut s = "aaa".to_string();
        assert!(update(&mut s, &json!({"oldText":"aa","newText":"b"})).is_err());
        let mut s = "a修改🔑".to_string();
        update(&mut s, &json!({"oldText":"修改","newText":"已改"})).unwrap();
        assert_eq!(s, "a已改🔑");
    }
    #[test]
    fn overlap_and_key_release() {
        let paths = Paths::default();
        let a = paths.acquire(Path::new("one"));
        assert!(Arc::ptr_eq(&a, &paths.acquire(Path::new("one"))));
        assert!(!Arc::ptr_eq(&a, &paths.acquire(Path::new("two"))));
        drop(a);
        let _b = paths.acquire(Path::new("three"));
        assert_eq!(paths.0.lock().unwrap().len(), 1);
    }
}
