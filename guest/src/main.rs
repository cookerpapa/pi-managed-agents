//! Unprivileged, connection-scoped Guest process for the four managed tools.
// frame.rs is vendored unchanged from pi v1.10.0. See PI-LICENSE.
mod files;
#[allow(dead_code)]
mod frame;
mod mount;
mod process;

use base64::{Engine, engine::general_purpose::STANDARD};
use frame::Frame;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
const LIMIT: usize = 32 * 1024;
const MAX_CALLS: usize = 24;
struct Control {
    mount: bool,
    cancel: AtomicBool,
    deadline: Instant,
}

struct State {
    jobs: Mutex<HashMap<u32, Arc<Control>>>,
    paths: files::Paths,
    text: bool,
    stop: AtomicBool,
    last: Mutex<Instant>,
}

fn bad(msg: &str) -> io::Error {
    io::Error::other(msg.to_owned())
}

fn field<'a>(v: &'a Value, k: &str) -> io::Result<&'a str> {
    v[k].as_str().ok_or_else(|| bad("Missing string field"))
}

fn check(c: &Control) -> io::Result<()> {
    if c.cancel.load(Ordering::Acquire) {
        return Err(bad("Cancelled. Partial effects may remain."));
    }
    if Instant::now() >= c.deadline {
        return Err(bad("Timed out. Partial effects may remain."));
    }
    Ok(())
}

fn bounded(text: &str) -> String {
    if text.len() <= LIMIT {
        return text.to_owned();
    }
    let mut end = LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1
    }
    format!("{}\n[Output truncated]", &text[..end])
}

fn ok(s: &str) -> Value {
    json!({ "text": bounded(s), "isError": false })
}

impl State {
    fn out(&self, data: &[u8]) -> io::Result<()> {
        let mut stdout = io::stdout().lock();
        if self.text {
            // BoxLite's Node binding yields text. Decoder rejoins the bytes before giving them to Pi.
            for piece in data.chunks(12288) {
                let mut line = STANDARD.encode(piece);
                line.push('\n');
                stdout.write_all(line.as_bytes())?;
            }
        } else {
            stdout.write_all(data)?
        }
        stdout.flush()
    }
    fn send(&self, kind: u8, id: u32, body: Value) -> io::Result<()> {
        let mut data = Vec::new();
        frame::write_frame(&mut data, &Frame::new(kind, id, body))?;
        self.out(&data)
    }
    fn refuse(&self, id: u32, code: &str, message: &str) -> io::Result<()> {
        self.send(frame::ERROR, id, json!({"code":code,"message":message}))
    }
    fn abort(&self) {
        self.stop.store(true, Ordering::Release);
        for c in self.jobs.lock().unwrap().values() {
            c.cancel.store(true, Ordering::Release)
        }
    }
    fn accept(self: &Arc<Self>, f: Frame) -> io::Result<()> {
        let id = f.id;
        let mount = f.json["op"] == "pma.mount";
        if !f.payload.is_empty()
            || (!mount && f.json["op"] != "pma.tool")
            || f.json.to_string().len() > 120_000
        {
            return self.refuse(id, "EINVAL", "Unsupported request");
        }
        let Some(timeout) = f.json["timeoutMs"]
            .as_u64()
            .filter(|t| *t > 0 && *t <= 660_000)
        else {
            return self.refuse(id, "EINVAL", "Invalid request timeout");
        };
        let control = Arc::new(Control {
            mount,
            cancel: AtomicBool::new(false),
            deadline: Instant::now() + Duration::from_millis(timeout),
        });
        {
            let mut jobs = self.jobs.lock().unwrap();
            if id == 0 || jobs.contains_key(&id) {
                return Err(bad("Repeated active request id"));
            }
            // Keep one check independent of the tool limit, even on a stalled filesystem.
            let checking = jobs.values().any(|c| c.mount);
            let tools = jobs.len() - usize::from(checking);
            if (mount && checking) || (!mount && tools >= MAX_CALLS) {
                drop(jobs);
                return self.refuse(id, "EBUSY", "Too many active calls");
            }
            jobs.insert(id, control.clone());
        }
        let state = self.clone();
        if thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(move || {
                let sent = if mount {
                    match mount::probe(&f.json) {
                        Ok(data) if check(&control).is_ok() => state.send(frame::RESULT, id, data),
                        _ => state.refuse(id, "EIO", "Mount check failed"),
                    }
                } else {
                    let r = files::run(&f.json, &control, &state.paths).unwrap_or_else(
                        |e| json!({ "isError": true, "text": bounded(&e.to_string()) }),
                    );
                    if control.cancel.load(Ordering::Acquire) {
                        state.refuse(id, "aborted", "Cancelled. Partial effects may remain.")
                    } else {
                        state.send(frame::RESULT, id, r)
                    }
                };
                state.jobs.lock().unwrap().remove(&id);
                if sent.is_err() {
                    state.abort()
                }
            })
            .is_err()
        {
            self.jobs.lock().unwrap().remove(&id);
            self.refuse(id, "EBUSY", "Could not start task")?;
        }
        Ok(())
    }
}

fn serve(state: &Arc<State>) -> io::Result<()> {
    let mut reader = io::stdin().lock();
    let mut hello = false;
    while let Some(f) = frame::read_frame(&mut reader)? {
        *state.last.lock().unwrap() = Instant::now();
        if state.stop.load(Ordering::Acquire) {
            break;
        }
        match f.kind {
            frame::PING => {}
            frame::CANCEL if hello => {
                if let Some(c) = state.jobs.lock().unwrap().get(&f.id) {
                    c.cancel.store(true, Ordering::Release)
                }
            }
            frame::REQUEST if !hello && f.json["op"] == "hello" && f.json["protocol"] == 1 => {
                let info = json!({
                    "protocol": 1, "version": env!("CARGO_PKG_VERSION"),
                    "os": "linux", "arch": std::env::consts::ARCH,
                    "separator": "/", "pid": std::process::id(),
                    "home": std::env::var("HOME").unwrap_or_default(), "cwd": "/",
                    "tmpdir": "/tmp", "driveCwds": {}, "features": ["pma.tool.v1", "pma.mount.v1"]
                });
                state.send(frame::RESULT, f.id, info)?;
                hello = true;
            }
            frame::REQUEST if hello => state.accept(f)?,
            _ => return Err(bad("Invalid protocol state")),
        }
    }
    Ok(())
}

fn drain(s: &State) {
    s.abort();
    for _ in 0..150 {
        if s.jobs.lock().unwrap().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn main() -> io::Result<()> {
    // SAFETY: geteuid reads the effective user ID and has no pointer arguments.
    if unsafe { libc::geteuid() } == 0 {
        return Err(bad("The tool process requires an unprivileged user"));
    }
    let args: Vec<_> = std::env::args().skip(1).collect();
    if !matches!(args.len(), 3 | 4)
        || args[0] != "serve"
        || args[1] != "--token"
        || args[2].len() != 32
        || !args[2].bytes().all(|b| b.is_ascii_hexdigit())
        || (args.len() == 4 && args[3] != "--text-out")
    {
        return Err(bad("Expected serve --token <32 hex digits> [--text-out]"));
    }
    let state = Arc::new(State {
        jobs: Mutex::new(HashMap::new()),
        paths: files::Paths::default(),
        text: args.len() == 4,
        stop: AtomicBool::new(false),
        last: Mutex::new(Instant::now()),
    });
    state.out(format!("PI-ENV {}\n", args[2]).as_bytes())?;
    let clock = state.clone();
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(5));
            if clock.stop.load(Ordering::Acquire) {
                return;
            }
            if clock.last.lock().unwrap().elapsed() > Duration::from_secs(30)
                || clock.send(frame::PING, 0, json!({})).is_err()
            {
                drain(&clock);
                std::process::exit(1)
            }
        }
    });
    let result = serve(&state);
    drain(&state);
    result
}
