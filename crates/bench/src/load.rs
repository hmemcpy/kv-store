use crate::config::{Config, Mode, Workload};
use crate::report::Distribution;
use crate::wire::Wire;
use kv_validation::{Client, Command, Reply};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::mpsc::{self, TryRecvError};
use std::thread;
use std::time::{Duration, Instant};

const WARMUP: u8 = b'w';
const MEASURED: u8 = b'm';

// SplitMix64 as a stateless mixer. Streams do not depend on execution or dispatch order.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

pub fn key(config: &Config, namespace: u8, id: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(config.key_bytes);
    bytes.push(namespace);
    bytes.extend(id.to_le_bytes());
    bytes.resize(config.key_bytes, b'k');
    bytes
}

pub fn payload(config: &Config) -> Vec<u8> {
    let mut bytes = vec![0; config.value_bytes];
    for (index, chunk) in (0u64..).zip(bytes.chunks_mut(8)) {
        for (byte, next) in chunk
            .iter_mut()
            .zip(mix(config.seed.wrapping_add(index)).to_le_bytes())
        {
            *byte = next;
        }
    }
    bytes
}

pub fn prefill(config: &Config, wire: Wire, client: &mut Client) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let value = payload(config);
    for id in 0..config.keys {
        require_ok(
            wire.request(client, Command::Set(key(config, b'k', id), value.clone()))?,
            "prefill",
        )?;
    }
    let checkpoint = key(config, b'c', 0);
    require_ok(
        wire.request(client, Command::Set(checkpoint.clone(), value.clone()))?,
        "restart checkpoint",
    )?;
    Ok((checkpoint, value))
}

fn require_ok(reply: Reply, operation: &str) -> io::Result<()> {
    if reply == Reply::Ok {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "{operation} was not acknowledged: {reply:?}"
        )))
    }
}

pub fn check_checkpoint(
    wire: Wire,
    client: &mut Client,
    key: &[u8],
    value: &[u8],
) -> io::Result<()> {
    match wire.request(client, Command::Get(key.to_vec()))? {
        Reply::Bulk(Some(bytes)) if bytes == value => Ok(()),
        _ => Err(io::Error::other(
            "acknowledged checkpoint missing or changed after restart",
        )),
    }
}

#[derive(Clone, Copy)]
struct Arrival {
    index: u64,
    scheduled: Instant,
}

#[derive(Default)]
struct Latencies {
    service: Distribution,
    arrival: Distribution,
}

impl Latencies {
    fn push(&mut self, scheduled: Instant, started: Instant, completed: Instant) {
        self.arrival.push(completed - scheduled);
        self.service.push(completed - started);
    }

    fn merge(&mut self, mut other: Self) {
        self.service.samples.append(&mut other.service.samples);
        self.arrival.samples.append(&mut other.arrival.samples);
    }

    fn write(&mut self, out: &mut impl Write, name: &str) -> io::Result<()> {
        self.service.write(out, &format!("{name}_service"))?;
        self.arrival.write(out, &format!("{name}_arrival"))
    }
}

#[derive(Default)]
struct Clients {
    get: Latencies,
    set: Latencies,
    rejected: Latencies,
    uncertain: Latencies,
    reply_codes: BTreeMap<String, usize>,
    transport: usize,
    request_bytes_sent: u64,
}

impl Clients {
    fn merge(&mut self, other: Self) {
        self.get.merge(other.get);
        self.set.merge(other.set);
        self.rejected.merge(other.rejected);
        self.uncertain.merge(other.uncertain);
        for (code, count) in other.reply_codes {
            *self.reply_codes.entry(code).or_default() += count;
        }
        self.transport += other.transport;
        self.request_bytes_sent += other.request_bytes_sent;
    }

    fn completed(&self) -> usize {
        self.get.service.samples.len() + self.set.service.samples.len()
    }
}

struct Worker<'a> {
    config: &'a Config,
    wire: Wire,
    address: SocketAddr,
    connection: Option<Client>,
    namespace: u8,
    value: Vec<u8>,
    delay: Duration,
    stats: Clients,
}

impl Worker<'_> {
    fn operation_key(&self, index: u64) -> (u64, Vec<u8>) {
        let random = mix(self
            .config
            .seed
            .wrapping_add(index.wrapping_mul(0x9e3779b97f4a7c15))
            ^ (u64::from(self.namespace) << 56));
        let distinct = self.config.workload == Workload::Distinct;
        let (namespace, id) = if distinct {
            (self.namespace, index)
        } else {
            (b'k', random % self.config.keys)
        };
        (random, key(self.config, namespace, id))
    }

    fn operation(&mut self, arrival: Arrival) {
        let started = Instant::now();
        let (random, key) = self.operation_key(arrival.index);
        let write = mix(random) % 100 < self.config.write_percent;
        for (byte, next) in self.value.iter_mut().take(8).zip(random.to_le_bytes()) {
            *byte = next;
        }
        let response = self.exchange(key, write);
        self.observe(arrival.scheduled, started, write, response);
    }

    fn observe(
        &mut self,
        scheduled: Instant,
        started: Instant,
        write: bool,
        response: io::Result<Reply>,
    ) {
        let completed = Instant::now();
        let stats = &mut self.stats;
        let latency = match response {
            Ok(Reply::Ok) if write => &mut stats.set,
            Ok(Reply::Bulk(Some(value)))
                if !write
                    && value.len() == self.config.value_bytes
                    && (self.config.pipeline_depth == 1 || value == self.value) =>
            {
                &mut stats.get
            }
            Ok(Reply::Error(error)) => {
                let code = error
                    .trim_start_matches('-')
                    .strip_prefix("ERR ")
                    .unwrap_or(&error)
                    .split_ascii_whitespace()
                    .next()
                    .unwrap_or("unclassified");
                let known_reject = matches!(
                    code,
                    "INVALID_REQUEST"
                        | "TOO_LARGE"
                        | "QUOTA_EXCEEDED"
                        | "BUSY"
                        | "DISK_LIMIT"
                        | "WRITES_UNAVAILABLE"
                );
                // Do not assume generic and unrecognized errors imply no logged write.
                let label = if known_reject || code == "OUTCOME_UNKNOWN" {
                    code
                } else {
                    "other_error"
                };
                *stats.reply_codes.entry(label.to_owned()).or_default() += 1;
                if known_reject {
                    &mut stats.rejected
                } else {
                    &mut stats.uncertain
                }
            }
            Ok(_) => {
                *stats
                    .reply_codes
                    .entry("unexpected_reply".to_owned())
                    .or_default() += 1;
                &mut stats.uncertain
            }
            Err(_) => {
                // A transport failure may follow a completed SET. Do not retry it.
                self.connection = None;
                stats.transport += 1;
                &mut stats.uncertain
            }
        };
        latency.push(scheduled, started, completed);
    }

    fn send(&mut self, frame: &[u8]) -> io::Result<()> {
        if self.connection.is_none() {
            self.connection = Some(Client::connect(self.address, self.config.timeout)?);
        }
        self.connection
            .as_mut()
            .ok_or_else(|| io::Error::other("client missing after connect"))?
            .send(frame)?;
        self.stats.request_bytes_sent += frame.len() as u64;
        Ok(())
    }

    fn read_reply(&mut self) -> io::Result<Reply> {
        self.connection
            .as_mut()
            .ok_or_else(|| io::Error::other("client disconnected"))?
            .read_reply()
    }

    fn exchange(&mut self, key: Vec<u8>, write: bool) -> io::Result<Reply> {
        let command = if write {
            Command::Set(key, std::mem::take(&mut self.value))
        } else {
            Command::Get(key)
        };
        let frame = self.wire.encode(&command);
        if let Command::Set(_, value) = command {
            self.value = value;
        }
        self.send(&frame)?;
        if !self.delay.is_zero() {
            thread::sleep(self.delay);
        }
        self.read_reply()
    }

    fn pipeline(&mut self, indices: impl Iterator<Item = u64>) {
        let mut remaining = indices.peekable();
        let mut frame = Vec::new();
        while remaining.peek().is_some() {
            let started = Instant::now();
            frame.clear();
            let mut count = 0;
            for id in remaining.by_ref().take(self.config.pipeline_depth) {
                let (_, key) = self.operation_key(id);
                frame.extend(self.wire.encode(&Command::Get(key)));
                count += 1;
            }
            let mut sent = self.send(&frame);
            for _ in 0..count {
                // All pending requests are independent GETs for the same prefilled bytes.
                // Sample reply arrivals from batch start without assuming a reply order.
                let reply = std::mem::replace(&mut sent, Ok(())).and_then(|()| self.read_reply());
                self.observe(started, started, false, reply);
            }
        }
    }
}

pub struct Load {
    pub offered: u64,
    pub dispatched: u64,
    pub no_idle: u64,
    pub elapsed: Duration,
    pub schedule_lag: Distribution,
    pub lag_over_interval: u64,
    clients: Clients,
}

impl Load {
    pub fn ops_per_second(&self) -> f64 {
        self.clients.completed() as f64 / self.elapsed.as_secs_f64()
    }

    pub fn write(&mut self, out: &mut impl Write) -> io::Result<()> {
        let c = &mut self.clients;
        let completed = c.completed();
        write!(
            out,
            "\toffered={}\tdispatched={}\taccepted_confirmed={}\tserver_admitted=unavailable\tcompleted={}\trejected={}\tuncertain={}\ttransport_errors={}\trequest_bytes_sent={}\tgenerator_no_idle={}\tgenerator_lag_ge_interval={}\telapsed_ns={}\tcompleted_per_s={:.3}\treply_codes={:?}",
            self.offered,
            self.dispatched,
            completed,
            completed,
            c.rejected.service.samples.len(),
            c.uncertain.service.samples.len(),
            c.transport,
            c.request_bytes_sent,
            self.no_idle,
            self.lag_over_interval,
            self.elapsed.as_nanos(),
            completed as f64 / self.elapsed.as_secs_f64(),
            c.reply_codes
        )?;
        self.schedule_lag.write(out, "scheduler_lag")?;
        c.get.write(out, "get")?;
        c.set.write(out, "set")?;
        c.rejected.write(out, "reject")?;
        c.uncertain.write(out, "uncertain")
    }
}

pub fn run(
    config: &Config,
    wire: Wire,
    endpoints: &[(SocketAddr, usize)],
    offered: u64,
    warmup: bool,
) -> io::Result<Load> {
    let namespace = if warmup { WARMUP } else { MEASURED };
    let open = config.mode != Mode::Closed;
    let checkpoint_key = key(config, b'c', 0);
    let (primary, _) = endpoints
        .first()
        .ok_or_else(|| io::Error::other("missing primary endpoint"))?;
    let mut idle_clients = Vec::with_capacity(config.idle_clients);
    for _ in 0..config.idle_clients {
        let mut client = Client::connect(*primary, config.timeout)?;
        if !matches!(
            wire.request(&mut client, Command::Get(checkpoint_key.clone()))?,
            Reply::Bulk(Some(_))
        ) {
            return Err(io::Error::other(
                "idle connection could not read checkpoint",
            ));
        }
        idle_clients.push(client);
    }
    thread::scope(|scope| {
        let (idle, ready) = mpsc::sync_channel::<usize>(config.clients);
        let mut senders = Vec::with_capacity(config.clients);
        let mut handles = Vec::with_capacity(config.clients);
        for (id, address) in endpoints
            .iter()
            .flat_map(|&(address, clients)| std::iter::repeat_n(address, clients))
            .enumerate()
        {
            if open {
                idle.try_send(id)
                    .map_err(|_| io::Error::other("could not reserve initial client slot"))?;
            }
            let worker_idle = idle.clone();
            let (tx, jobs) = mpsc::sync_channel::<Arrival>(1);
            senders.push(tx);
            let mut worker = Worker {
                config,
                wire,
                address,
                namespace,
                connection: Some(Client::connect(address, config.timeout)?),
                value: payload(config),
                delay: if id < config.slow_clients {
                    config.slow
                } else {
                    Duration::ZERO
                },
                stats: Clients::default(),
            };
            handles.push(
                thread::Builder::new()
                    .name(format!("bench-client-{id}"))
                    .spawn_scoped(scope, move || {
                        if open {
                            while let Ok(job) = jobs.recv() {
                                worker.operation(job);
                                if worker_idle.send(id).is_err() {
                                    break;
                                }
                            }
                        } else if jobs.recv().is_ok() {
                            let indices = (id as u64..offered).step_by(config.clients);
                            if config.pipeline_depth > 1 {
                                worker.pipeline(indices);
                            } else {
                                for index in indices {
                                    worker.operation(Arrival {
                                        index,
                                        scheduled: Instant::now(),
                                    });
                                }
                            }
                        }
                        worker.stats
                    })?,
            );
        }
        drop(idle);
        let start = Instant::now();
        let mut load = Load {
            offered,
            dispatched: offered,
            no_idle: 0,
            elapsed: Duration::ZERO,
            schedule_lag: Distribution::default(),
            lag_over_interval: 0,
            clients: Clients::default(),
        };
        if let Mode::Open { rate, burst } = config.mode {
            let interval = Duration::from_nanos(burst * 1_000_000_000 / rate);
            for index in 0..offered {
                let scheduled = start + config.mode.offset(index);
                while let Some(wait) = scheduled
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                {
                    thread::sleep(wait);
                }
                let lag = scheduled.elapsed();
                load.schedule_lag.push(lag);
                load.lag_over_interval += u64::from(lag >= interval);
                let id = match ready.try_recv() {
                    Ok(id) => id,
                    Err(TryRecvError::Empty) => {
                        load.no_idle += 1;
                        continue;
                    }
                    Err(TryRecvError::Disconnected) => {
                        return Err(io::Error::other("all load workers disconnected"));
                    }
                };
                senders
                    .get(id)
                    .ok_or_else(|| io::Error::other("invalid idle worker ID"))?
                    .try_send(Arrival { index, scheduled })
                    .map_err(|_| io::Error::other("idle worker cannot accept an arrival"))?;
            }
            load.dispatched -= load.no_idle;
        } else {
            for sender in &senders {
                sender
                    .try_send(Arrival {
                        index: 0,
                        scheduled: start,
                    })
                    .map_err(|_| io::Error::other("failed to start closed-loop client"))?;
            }
        }
        drop(senders);
        drop(ready);
        let mut stats = Vec::with_capacity(handles.len());
        for handle in handles {
            stats.push(
                handle
                    .join()
                    .map_err(|_| io::Error::other("load client panicked"))?,
            );
        }
        load.elapsed = start.elapsed();
        for client in &mut idle_clients {
            if !matches!(
                wire.request(client, Command::Get(checkpoint_key.clone()))?,
                Reply::Bulk(Some(_))
            ) {
                return Err(io::Error::other(
                    "idle connection did not survive the load phase",
                ));
            }
        }
        for client in stats {
            load.clients.merge(client);
        }
        Ok(load)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stateless_mix_vectors_are_stable() {
        assert_eq!(mix(1), 0x5692161d100b05e5);
        assert_eq!(mix(0x9e3779b97f4a7c15), 0xe220a8397b1dcdaf);
    }
}
