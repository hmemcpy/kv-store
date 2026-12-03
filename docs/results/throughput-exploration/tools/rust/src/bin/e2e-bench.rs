//! Exploration only: a small load generator for the real server binaries over
//! loopback TCP. It reports completed operations per second and reply latency.
//! Scratch tool, not repository code. The generator shares this machine's CPUs
//! with the server, so its absolute numbers describe this orb only.
//!
//!   e2e-bench SERVER_BINARY DATA_DIR KEYS WORKLOAD ...
//!
//! Workloads:
//!   get   CONNS SECONDS              one GET in flight per connection
//!   getpipe CONNS DEPTH SECONDS      DEPTH GETs sent together, then DEPTH replies read
//!   setpipe CONNS DEPTH SECONDS VALUE_BYTES   the same for SETs
//!   set   CONNS SECONDS VALUE_BYTES  one SET in flight per connection (overwrites)
//!   mixed CONNS SECONDS GET_PERCENT VALUE_BYTES
//!   exactpipe CONNS DEPTH ROUNDS         the same for pipelined GETs
//!   exact CONNS GET_PERCENT VALUE_BYTES OPS   a counted run for the syscall counter:
//!                                             every connection does OPS/CONNS operations,
//!                                             then the run stops (throughput is not reported)

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

struct Server {
    child: Child,
    stdin: ChildStdin,
    _stdout: BufReader<std::process::ChildStdout>,
    addr: SocketAddr,
}

impl Server {
    fn start(binary: &str, dir: &Path) -> Self {
        let mut command = Command::new(binary);
        command
            .arg("--data-dir")
            .arg(dir)
            .args([
                "--bind",
                "127.0.0.1:0",
                "--max-connections",
                "1024",
                "--queue-capacity",
                "1024",
                "--inflight-bytes",
                "4294967296",
                "--io-timeout-ms",
                "60000",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        // The syscall counter must load into the server only, never into this generator.
        if let Ok(value) = std::env::var("SERVER_LD_PRELOAD") {
            command.env("LD_PRELOAD", value);
        }
        if let Ok(value) = std::env::var("SERVER_COUNT_OUT") {
            command.env("COUNT_OUT", value);
        }
        let mut child = command.spawn().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        assert!(line.starts_with("LISTENING "), "unexpected readiness line: {line}");
        let addr: SocketAddr = line["LISTENING ".len()..].trim().parse().unwrap();
        Self {
            stdin: child.stdin.take().unwrap(),
            child,
            _stdout: stdout,
            addr,
        }
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn stop(mut self) {
        let _ = self.stdin.write_all(b"shutdown\n");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match self.child.try_wait() {
                Ok(Some(status)) => {
                    assert!(status.success(), "server exited with {status}");
                    break;
                }
                Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
                _ => {
                    let _ = self.child.kill();
                    panic!("server did not stop in time");
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Get,
    Set,
}

fn frame(kind: Kind, key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + value.len() + 48);
    let args: [&[u8]; 3] = [if kind == Kind::Get { b"GET" } else { b"SET" }, key, value];
    let count = if kind == Kind::Get { 2 } else { 3 };
    out.extend_from_slice(format!("*{count}\r\n").as_bytes());
    for arg in &args[..count] {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn key(i: usize) -> Vec<u8> {
    format!("key:{i:08}").into_bytes()
}

/// A connection with a reply buffer. Each reply is read as it completes.
struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    pos: usize,
    len: usize,
}

impl Conn {
    fn open(addr: SocketAddr, reply_bytes: usize) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            buf: vec![0; reply_bytes.max(64 * 1024) + 4096],
            pos: 0,
            len: 0,
        }
    }

    fn fill(&mut self) {
        if self.pos == self.len {
            self.pos = 0;
            self.len = 0;
        } else if self.len == self.buf.len() {
            self.buf.copy_within(self.pos..self.len, 0);
            self.len -= self.pos;
            self.pos = 0;
        }
        let n = self.stream.read(&mut self.buf[self.len..]).unwrap();
        assert!(n > 0, "server closed the connection");
        self.len += n;
    }

    /// Returns the next CRLF-terminated line without its terminator.
    fn line(&mut self) -> &[u8] {
        loop {
            if let Some(at) = self.buf[self.pos..self.len].windows(2).position(|w| w == b"\r\n") {
                let line = self.pos..self.pos + at;
                self.pos += at + 2;
                return &self.buf[line];
            }
            self.fill();
        }
    }

    /// Reads one reply. Returns the payload for a value reply, or empty for a missing key.
    fn reply(&mut self, kind: Kind) -> Vec<u8> {
        let line = self.line().to_vec();
        match line.first() {
            Some(b'$') if kind == Kind::Get => {
                let size: i64 = std::str::from_utf8(&line[1..]).unwrap().parse().unwrap();
                if size < 0 {
                    // `$-1` is a missing key, which this generator only sees for a lost reply.
                    return Vec::new();
                }
                let size = size as usize;
                loop {
                    if self.len - self.pos >= size + 2 {
                        let value = self.buf[self.pos..self.pos + size].to_vec();
                        assert_eq!(&self.buf[self.pos + size..self.pos + size + 2], b"\r\n");
                        self.pos += size + 2;
                        return value;
                    }
                    self.fill();
                }
            }
            Some(b'$') => {
                assert_eq!(line, b"$-1", "unexpected reply ${}", String::from_utf8_lossy(&line[1..]));
                Vec::new()
            }
            Some(b'+') => {
                assert_eq!(line, b"+OK", "unexpected reply");
                Vec::new()
            }
            other => panic!("unexpected reply marker {other:?}: {}", String::from_utf8_lossy(&line)),
        }
    }
}

/// CPU ticks (100 per second) and context switches of one process, summed over
/// its live threads. Connection threads must still exist when this is read.
#[derive(Clone, Copy)]
struct ServerStat {
    user_ticks: u64,
    kernel_ticks: u64,
    switches: u64,
}

impl ServerStat {
    /// Microseconds of CPU per operation, user and kernel, plus switches per operation.
    fn per_op(self, earlier: Self, ops: usize) -> (f64, f64, f64) {
        let ops = ops.max(1) as f64;
        (
            (self.user_ticks - earlier.user_ticks) as f64 * 10_000.0 / ops,
            (self.kernel_ticks - earlier.kernel_ticks) as f64 * 10_000.0 / ops,
            (self.switches - earlier.switches) as f64 / ops,
        )
    }
}

fn server_stat(pid: u32) -> ServerStat {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let after = &stat[stat.rfind(')').unwrap() + 2..];
    let fields: Vec<&str> = after.split_whitespace().collect();
    let utime: u64 = fields[11].parse().unwrap();
    let stime: u64 = fields[12].parse().unwrap();
    let mut switches = 0;
    for entry in std::fs::read_dir(format!("/proc/{pid}/task")).unwrap() {
        let status = std::fs::read_to_string(entry.unwrap().path().join("status")).unwrap();
        for line in status.lines() {
            if line.starts_with("voluntary_ctxt_switches:") || line.starts_with("nonvoluntary_ctxt_switches:") {
                switches += line.split_whitespace().last().unwrap().parse::<u64>().unwrap();
            }
        }
    }
    ServerStat { user_ticks: utime, kernel_ticks: stime, switches }
}

struct Totals {
    ops: AtomicUsize,
    bytes: AtomicUsize,
    errors: AtomicUsize,
}

fn percentile(mut samples: Vec<u64>, fraction: usize) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    samples[samples.len() * fraction / 100]
}

fn report(
    name: &str,
    conns: usize,
    seconds: f64,
    totals: &Totals,
    samples: Vec<Vec<u64>>,
    before: ServerStat,
    after: ServerStat,
) {
    let all: Vec<u64> = samples.iter().flatten().copied().collect();
    let ops = totals.ops.load(Relaxed) as f64;
    println!(
        "| {name} | {conns} | {:.0} | {:.1} | {:.1} | {} | {:.1} | {:.1} | {:.2} | {:.1} |",
        ops / seconds,
        percentile(all.clone(), 50) as f64 / 1e3,
        percentile(all.clone(), 99) as f64 / 1e3,
        totals.errors.load(Relaxed),
        after.per_op(before, totals.ops.load(Relaxed)).0,
        after.per_op(before, totals.ops.load(Relaxed)).1,
        after.per_op(before, totals.ops.load(Relaxed)).2,
        totals.bytes.load(Relaxed) as f64 / seconds / (1u64 << 20) as f64,
    );
}

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 6 {
        panic!("usage: e2e-bench SERVER DATA_DIR KEYS WORKLOAD ...");
    }
    let server_binary = &args[1];
    let dir = Path::new(&args[2]);
    let keys: usize = args[3].parse().unwrap();
    let workload = args[4].as_str();
    let extra: Vec<usize> = args[5..].iter().map(|a| a.parse().unwrap()).collect();

    std::fs::create_dir_all(dir).unwrap();
    if std::fs::read_dir(dir).unwrap().next().is_some() {
        panic!("data directory must be empty: {}", dir.display());
    }
    let server = Server::start(server_binary, dir);
    let get_frames: Vec<Vec<u8>> = (0..keys).map(|i| frame(Kind::Get, &key(i), b"")).collect();

    // Prefill with many connections so the writer batches: one closed loop of SETs per connection.
    let value_bytes = match workload {
        "set" | "mixed" | "exact" => extra[2],
        "setpipe" => extra[3],
        _ => 16,
    };
    let set_value = vec![b'v'; value_bytes];
    let prefill_start = Instant::now();
    let prefill_conns = 128.min(keys);
    thread::scope(|scope| {
        for c in 0..prefill_conns {
            let server = &server;
            let set_value = &set_value;
            scope.spawn(move || {
                let mut conn = Conn::open(server.addr, 64);
                let mut i = c;
                while i < keys {
                    conn.stream.write_all(&frame(Kind::Set, &key(i), set_value)).unwrap();
                    conn.reply(Kind::Set);
                    i += prefill_conns;
                }
            });
        }
    });
    eprintln!(
        "prefilled {keys} keys in {:.2?} ({:.0} SET/s) at {server_binary}",
        prefill_start.elapsed(),
        keys as f64 / prefill_start.elapsed().as_secs_f64()
    );

    println!("| workload | connections | ops/s | p50 us | p99 us | errors | server user CPU us per op | server kernel CPU us per op | server context switches per op | request MiB/s |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    match workload {
        "get" | "set" | "mixed" => {
            let (conns, seconds, get_percent) = match workload {
                "get" => (extra[0], extra[1] as f64, 100),
                "set" => (extra[0], extra[1] as f64, 0),
                _ => (extra[0], extra[1] as f64, extra[2].min(100)),
            };
            let seconds = seconds.max(0.001);
            let value_bytes = match workload {
                "mixed" => extra[3],
                other if other == "set" => extra[2],
                _ => 16,
            };
            run_closed(&server, &get_frames, conns, seconds, get_percent, &vec![b'v'; value_bytes], workload);
        }
        "getpipe" => {
            let (conns, depth, seconds) = (extra[0], extra[1], extra[2] as f64);
            run_pipelined(&server, &get_frames, Kind::Get, conns, depth, seconds, "GET");
        }
        "setpipe" => {
            let (conns, depth, seconds) = (extra[0], extra[1], extra[2] as f64);
            let set_frames: Vec<Vec<u8>> =
                (0..keys).map(|i| frame(Kind::Set, &key(i), &set_value)).collect();
            run_pipelined(&server, &set_frames, Kind::Set, conns, depth, seconds, "SET");
        }
        "exact" => {
            let (conns, get_percent, value_bytes, ops) = (extra[0], extra[1], extra[2], extra[3]);
            let done = run_exact(&server, &get_frames, conns, get_percent, &vec![b'v'; value_bytes], ops / conns);
            println!("counted run: {done} operations on {conns} connections");
        }
        "exactpipe" => {
            let (conns, depth, rounds) = (extra[0], extra[1], extra[2]);
            thread::scope(|scope| {
                for c in 0..conns {
                    let server = &server;
                    let get_frames = &get_frames;
                    scope.spawn(move || {
                        let mut conn = Conn::open(server.addr, 64);
                        let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (c as u64 + 1).wrapping_mul(0x1234_5678_9abc_def);
                        let mut batch = Vec::with_capacity(depth * 40);
                        for _ in 0..rounds {
                            batch.clear();
                            for _ in 0..depth {
                                state = random(&mut state);
                                batch.extend_from_slice(&get_frames[state as usize % get_frames.len()]);
                            }
                            conn.stream.write_all(&batch).unwrap();
                            for _ in 0..depth {
                                conn.reply(Kind::Get);
                            }
                        }
                    });
                }
            });
            println!("counted run: {} pipelined GETs on {conns} connections", conns * depth * rounds);
        }
        other => panic!("unknown workload {other}"),
    }
    server.stop();
}

/// Runs a fixed number of operations per connection. Returns the operations completed.
fn run_exact(
    server: &Server,
    get_frames: &[Vec<u8>],
    conns: usize,
    get_percent: usize,
    set_value: &[u8],
    per_connection: usize,
) -> usize {
    let done = AtomicUsize::new(0);
    thread::scope(|scope| {
        for c in 0..conns {
            let server = server;
            let get_frames = get_frames;
            let set_value = set_value;
            let done = &done;
            scope.spawn(move || {
                let mut conn = Conn::open(server.addr, set_value.len());
                let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (c as u64 + 1).wrapping_mul(0x1234_5678_9abc_def);
                for _ in 0..per_connection {
                    state = random(&mut state);
                    let i = state as usize % get_frames.len();
                    let kind = if state % 100 < get_percent as u64 { Kind::Get } else { Kind::Set };
                    let request = match kind {
                        Kind::Get => get_frames[i].clone(),
                        Kind::Set => frame(Kind::Set, &key(i), set_value),
                    };
                    conn.stream.write_all(&request).unwrap();
                    conn.reply(kind);
                    done.fetch_add(1, Relaxed);
                }
            });
        }
    });
    done.load(Relaxed)
}

fn run_closed(
    server: &Server,
    get_frames: &[Vec<u8>],
    conns: usize,
    seconds: f64,
    get_percent: usize,
    set_value: &[u8],
    name: &str,
) {
    let totals = Totals {
        ops: AtomicUsize::new(0),
        bytes: AtomicUsize::new(0),
        errors: AtomicUsize::new(0),
    };
    let before = server_stat(server.pid());
    let barrier = Barrier::new(conns + 1);
    let finished = Barrier::new(conns + 1);
    let release = Barrier::new(conns + 1);
    let after = std::cell::Cell::new(before);
    let samples: Vec<Vec<u64>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..conns)
            .map(|c| {
                let server = server;
                let get_frames = get_frames;
                let set_value = set_value;
                let finished = &finished;
                let release = &release;
                let totals = &totals;
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut conn = Conn::open(server.addr, set_value.len());
                    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (c as u64 + 1).wrapping_mul(0x1234_5678_9abc_def);
                    let mut samples = Vec::new();
                    barrier.wait();
                    let deadline = Instant::now() + Duration::from_secs_f64(seconds);
                    while Instant::now() < deadline {
                        state = random(&mut state);
                        let i = state as usize % get_frames.len();
                        let kind = if state % 100 < get_percent as u64 {
                            Kind::Get
                        } else {
                            Kind::Set
                        };
                        let request = match kind {
                            Kind::Get => get_frames[i].clone(),
                            Kind::Set => frame(Kind::Set, &key(i), set_value),
                        };
                        let start = Instant::now();
                        if conn.stream.write_all(&request).is_err() {
                            totals.errors.fetch_add(1, Relaxed);
                            break;
                        }
                        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| conn.reply(kind))) {
                            Ok(_) => {
                                samples.push(start.elapsed().as_nanos() as u64);
                                totals.bytes.fetch_add(request.len(), Relaxed);
                            }
                            Err(_) => {
                                totals.errors.fetch_add(1, Relaxed);
                                break;
                            }
                        }
                        totals.ops.fetch_add(1, Relaxed);
                    }
                    // Hold the socket open so the server's connection thread still exists.
                    finished.wait();
                    release.wait();
                    samples
                })
            })
            .collect();
        barrier.wait();
        finished.wait();
        after.set(server_stat(server.pid()));
        release.wait();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    report(name, conns, seconds, &totals, samples, before, after.get());
}

fn run_pipelined(
    server: &Server,
    frames: &[Vec<u8>],
    kind: Kind,
    conns: usize,
    depth: usize,
    seconds: f64,
    name: &str,
) {
    let totals = Totals {
        ops: AtomicUsize::new(0),
        bytes: AtomicUsize::new(0),
        errors: AtomicUsize::new(0),
    };
    let before = server_stat(server.pid());
    let barrier = Barrier::new(conns + 1);
    let finished = Barrier::new(conns + 1);
    let release = Barrier::new(conns + 1);
    let after = std::cell::Cell::new(before);
    let samples: Vec<Vec<u64>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..conns)
            .map(|c| {
                let server = server;
                let frames = frames;
                let totals = &totals;
                let barrier = &barrier;
                let finished = &finished;
                let release = &release;
                scope.spawn(move || {
                    let mut conn = Conn::open(server.addr, frames[0].len());
                    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (c as u64 + 1).wrapping_mul(0x1234_5678_9abc_def);
                    let mut batch = Vec::with_capacity(depth * (frames[0].len() + 8));
                    let mut samples = Vec::new();
                    barrier.wait();
                    let deadline = Instant::now() + Duration::from_secs_f64(seconds);
                    while Instant::now() < deadline {
                        batch.clear();
                        for _ in 0..depth {
                            state = random(&mut state);
                            batch.extend_from_slice(&frames[state as usize % frames.len()]);
                        }
                        let start = Instant::now();
                        conn.stream.write_all(&batch).unwrap();
                        for _ in 0..depth {
                            conn.reply(kind);
                        }
                        samples.push(start.elapsed().as_nanos() as u64);
                        totals.ops.fetch_add(depth, Relaxed);
                        totals.bytes.fetch_add(batch.len(), Relaxed);
                    }
                    // Hold the socket open so the server's connection thread still exists.
                    finished.wait();
                    release.wait();
                    samples
                })
            })
            .collect();
        barrier.wait();
        finished.wait();
        after.set(server_stat(server.pid()));
        release.wait();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    report(
        &format!("{name} pipelined, depth {depth}"),
        conns,
        seconds,
        &totals,
        samples,
        before,
        after.get(),
    );
}
