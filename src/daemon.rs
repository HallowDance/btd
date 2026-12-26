//! `btd daemon`: auto-reconnect, audio switching, pairing and the Varlink
//! service.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail};
use futures_util::Stream;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{info, warn};
use zbus::{Connection, ObjectPath};
use zlink::{Reply, Server, Service, interface, tokio::unix};

use crate::{
    agent, audio,
    bluez::{self, Device},
    ipc::{self, BtdError, Connected, DeviceList, Done, Event, Power, Status},
    rfkill,
    wake::{self, Wake},
};

const TICK: Duration = Duration::from_secs(10);
const BACKOFF_MIN: Duration = Duration::from_secs(15);
/// Polling cap for devices that give no sign when they come back; most are
/// picked up sooner through [`wake`] events.
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// After this long without reaching the device, it is most likely off or
/// away; retry only every [`SLOW_RETRY`] so btd doesn't page it all day.
/// A [`Wake`] event restarts the fast cycle.
const SLOW_AFTER: Duration = Duration::from_secs(2 * 60 * 60);
const SLOW_RETRY: Duration = Duration::from_secs(60 * 60);
/// Wait after a wake-up event before connecting, so a headset that is
/// connecting itself can bring up audio without btd getting in the way.
/// Device events this soon after an attempt are taken as caused by it.
const SETTLE: Duration = Duration::from_secs(3);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const PAIR_TIMEOUT: Duration = Duration::from_secs(60);
/// How long BlueZ gets to look up a newly paired device's profiles.
const SERVICES_TIMEOUT: Duration = Duration::from_secs(10);
/// How long `btd pair` without a device waits for a new headset to show up.
const PAIR_SEARCH: Duration = Duration::from_secs(30);
/// Wait after a BlueZ signal before reading the status again, so a burst of
/// them (a device connecting, a scan) gives one read.
const STATUS_SETTLE: Duration = Duration::from_millis(200);
/// How long BlueZ gets to notice that rfkill unblocked the adapter.
const UNBLOCK_TIMEOUT: Duration = Duration::from_secs(3);

/// What connect, pair and scan say while the adapter is off.
const OFF: &str = "Bluetooth is off; run \"btd power on\"";

pub struct Shared {
    bus: Connection,
    /// Devices the user disconnected on purpose; not auto-reconnected until
    /// the user connects them again. Kept in [`HELD_FILE`] across restarts.
    held: Mutex<HashSet<String>>,
    /// Address of the last connected audio device.
    last: Mutex<Option<String>>,
    /// Device numbers handed out so far.
    numbers: Mutex<Numbers>,
    /// Number of scans/pairings currently needing discovery.
    discovery_users: tokio::sync::Mutex<usize>,
    /// Devices `btd pair` is pairing right now; the agent accepts pairing
    /// requests only from these.
    pair_windows: PairWindows,
    /// Marked on every BlueZ signal, for `btd status --follow`.
    changes: watch::Sender<()>,
}

impl Shared {
    /// What a running `btd pair` is pairing the device at `path` for, if it
    /// is pairing it.
    pub fn pair_window(&self, path: &str) -> Option<PairFor> {
        self.pair_windows.open(path, Instant::now())
    }

    /// All devices, paired ones first and numbered (see [`Numbers`]).
    async fn devices(&self) -> Result<Vec<Device>> {
        let mut all = bluez::devices(&self.bus).await?;
        self.numbers.lock().unwrap().assign(&mut all);
        Ok(all)
    }

    /// The adapter's power and the connected devices, for `btd status`.
    async fn status(&self) -> Result<Status> {
        let powered = bluez::powered(&self.bus).await?;
        let connected = if powered {
            self.devices()
                .await?
                .into_iter()
                .filter(|d| d.connected)
                .map(|d| Connected {
                    name: d.name,
                    address: d.address,
                    audio: d.audio_connected,
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok(Status { powered, connected })
    }

    /// Find a device by address, name, or number from `btd list` or
    /// `btd scan`; see [`Numbers::find`].
    async fn find(&self, query: &str, from: Listing) -> Result<Device> {
        let all = self.devices().await?;
        self.numbers.lock().unwrap().find(&all, query, from)
    }

    /// Fail with [`OFF`] unless the adapter is powered on.
    async fn require_powered(&self) -> Result<()> {
        if !bluez::powered(&self.bus).await? {
            bail!(OFF);
        }
        Ok(())
    }

    async fn start_discovery(&self) -> Result<()> {
        let mut users = self.discovery_users.lock().await;
        if *users == 0 {
            bluez::adapter(&self.bus)
                .await?
                .start_discovery()
                .await
                .context("cannot start discovery")?;
            info!("discovery started");
        }
        *users += 1;
        Ok(())
    }

    async fn stop_discovery(&self) {
        let mut users = self.discovery_users.lock().await;
        *users = users.saturating_sub(1);
        if *users == 0 {
            match bluez::adapter(&self.bus).await {
                Ok(a) => {
                    let _ = a.stop_discovery().await;
                    info!("discovery stopped");
                }
                Err(e) => warn!("cannot stop discovery: {e:#}"),
            }
        }
    }

    fn set_last(&self, address: Option<&str>) {
        save_state(LAST_FILE, address.unwrap_or_default());
        *self.last.lock().unwrap() = address.map(str::to_owned);
    }

    /// Stop auto-reconnecting `address` until [`Self::release`].
    fn hold(&self, address: &str) {
        let mut held = self.held.lock().unwrap();
        if held.insert(address.to_owned()) {
            save_state(HELD_FILE, &held_contents(&held));
        }
    }

    /// Let `address` be auto-reconnected again.
    fn release(&self, address: &str) {
        let mut held = self.held.lock().unwrap();
        if held.remove(address) {
            save_state(HELD_FILE, &held_contents(&held));
        }
    }
}

/// Why `btd pair` is pairing a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PairFor {
    /// The user named the device.
    Chosen,
    /// `btd pair` without a device picked it as a headset by the class it
    /// claims, so it gets no more than a headset needs.
    Headset,
}

/// Pairing windows of the `btd pair` calls currently running, each for one
/// device, so overlapping calls don't close each other's window.
#[derive(Default)]
struct PairWindows {
    next: Mutex<u64>,
    open: Mutex<Vec<(u64, String, Instant, PairFor)>>,
}

impl PairWindows {
    /// Accept pairing from the device at `path` until `until` or until the
    /// returned guard is dropped, whichever comes first.
    fn open_for(&self, path: &str, until: Instant, purpose: PairFor) -> PairWindow<'_> {
        let id = {
            let mut next = self.next.lock().unwrap();
            *next += 1;
            *next
        };
        self.open
            .lock()
            .unwrap()
            .push((id, path.to_owned(), until, purpose));
        PairWindow { windows: self, id }
    }

    /// The purpose of the open windows for `path`, [`PairFor::Headset`] if
    /// any of them is for that.
    fn open(&self, path: &str, now: Instant) -> Option<PairFor> {
        self.open
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, p, until, _)| p == path && now < *until)
            .map(|(.., purpose)| *purpose)
            .max()
    }
}

/// Closes its pairing window when dropped, also if `btd pair` is cancelled.
struct PairWindow<'a> {
    windows: &'a PairWindows,
    id: u64,
}

impl Drop for PairWindow<'_> {
    fn drop(&mut self) {
        self.windows
            .open
            .lock()
            .unwrap()
            .retain(|(id, ..)| *id != self.id);
    }
}

pub async fn run() -> Result<()> {
    // Before anything else, so a second daemon leaves the first one alone.
    let path = ipc::socket_path()?;
    claim_socket(&path)?;
    if state_dir().is_none() {
        warn!(
            "neither XDG_STATE_HOME nor HOME is set; the last device and held devices won't be remembered"
        );
    }
    let bus = Connection::system().await.context("system D-Bus")?;
    let last = load_state(LAST_FILE)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let held = load_state(HELD_FILE)
        .map(|s| parse_held(&s))
        .unwrap_or_default();
    if !held.is_empty() {
        info!("not reconnecting until connected again: {held:?}");
    }
    let shared = Arc::new(Shared {
        bus,
        held: Mutex::new(held),
        last: Mutex::new(last),
        numbers: Mutex::default(),
        discovery_users: tokio::sync::Mutex::new(0),
        pair_windows: PairWindows::default(),
        changes: watch::Sender::new(()),
    });

    // Without the agent pairing can't work, so its end is the daemon's end
    // and systemd restarts both.
    let agent = tokio::spawn(agent::serve(shared.bus.clone(), shared.clone()));

    // PipeWire restarts (e.g. on updates) end the connection; reconnect.
    std::thread::Builder::new()
        .name("pipewire".into())
        .spawn(|| {
            loop {
                if let Err(e) = audio::run() {
                    warn!("lost PipeWire: {e:#}; reconnecting in 3 s");
                }
                std::thread::sleep(Duration::from_secs(3));
            }
        })?;

    let listener = unix::bind(&path)?;
    let server = Server::new(listener, BtdService(Btd(shared.clone())));
    info!("listening on {}", path.display());

    let (wake_tx, wakes) = mpsc::channel(64);
    tokio::spawn({
        let bus = shared.bus.clone();
        let changes = shared.changes.clone();
        async move {
            if let Err(e) = wake::watch(bus, wake_tx, changes).await {
                warn!("not watching for Bluetooth events: {e:#}");
            }
        }
    });

    tokio::select! {
        r = server.run() => r.context("varlink server")?,
        () = reconnect_loop(shared, wakes) => {}
        r = agent => match r.context("pairing agent")? {
            Ok(()) => bail!("pairing agent stopped"),
            Err(e) => return Err(e.context("pairing agent stopped")),
        },
    }
    Ok(())
}

/// Which listing a device number comes from.
#[derive(Clone, Copy)]
enum Listing {
    /// `btd list`: paired devices, for connect, disconnect and remove.
    Paired,
    /// `btd scan`: unpaired devices, for pair.
    Scan,
}

/// Device numbers. Paired devices and scanned ones are numbered apart, so
/// the few paired ones keep small numbers however crowded a scan gets, and
/// each listing only shows the numbers its commands take.
///
/// A number always means the device it was shown for: when BlueZ drops a
/// scanned device (unpaired ones go some 30 s after a scan stops seeing
/// them), its number fails instead of moving to the next device.
#[derive(Default)]
struct Numbers {
    /// A paired device keeps its number until it is unpaired; a newly
    /// paired one gets the lowest free number.
    paired: HashMap<String, u32>,
    /// Unpaired devices the last `btd scan` showed, in the order it found
    /// them; number n is `scan[n - 1]`.
    scan: Vec<String>,
}

impl Numbers {
    /// Number the paired `devices` and sort them: paired ones first by
    /// number, then the others by name. Unpaired devices get number 0; their
    /// numbers come from [`Numbers::scanned`]. At startup the named paired
    /// devices get the low numbers, in name order.
    fn assign(&mut self, devices: &mut [Device]) {
        self.paired
            .retain(|a, _| devices.iter().any(|d| d.paired && &d.address == a));
        let mut new: Vec<_> = devices
            .iter()
            .filter(|d| d.paired && !self.paired.contains_key(&d.address))
            .collect();
        new.sort_by_cached_key(|d| (!d.named, d.name.to_lowercase()));
        for d in new {
            let n = (1..)
                .find(|n| !self.paired.values().any(|m| m == n))
                .unwrap();
            self.paired.insert(d.address.clone(), n);
        }
        for d in devices.iter_mut() {
            d.number = self.paired.get(&d.address).copied().unwrap_or(0);
        }
        devices.sort_by_cached_key(|d| (!d.paired, d.number, !d.named, d.name.to_lowercase()));
    }

    /// Start numbering scanned devices from 1 again.
    fn new_scan(&mut self) {
        self.scan.clear();
    }

    /// The scan number of the unpaired device at `address`, giving it the
    /// next one if it has none yet.
    fn scanned(&mut self, address: &str) -> u32 {
        let i = match self.scan.iter().position(|a| a == address) {
            Some(i) => i,
            None => {
                self.scan.push(address.to_owned());
                self.scan.len() - 1
            }
        };
        i as u32 + 1
    }

    /// Find a device by exact address, number in listing `from`, or name
    /// (see [`bluez::find`]). `devices` must come from [`Numbers::assign`].
    fn find(&self, devices: &[Device], query: &str, from: Listing) -> Result<Device> {
        let Ok(n) = query.parse::<u32>() else {
            return bluez::find(devices, query);
        };
        let found = match from {
            Listing::Paired => devices.iter().find(|d| d.paired && d.number == n),
            Listing::Scan => {
                let Some(address) = n.checked_sub(1).and_then(|i| self.scan.get(i as usize)) else {
                    bail!("no device number {n} in the last `btd scan`");
                };
                match devices.iter().find(|d| &d.address == address) {
                    Some(d) => Some(d),
                    None => bail!("device {n} ({address}) is gone; run `btd scan` again"),
                }
            }
        };
        match found {
            Some(d) => Ok(d.clone()),
            None => bail!("no paired device number {n}; see `btd list`"),
        }
    }
}

/// Clear the way for binding `path`, unless a daemon is listening there.
/// Only a socket nobody answers on (left by a crash) is removed.
fn claim_socket(path: &Path) -> Result<()> {
    if std::os::unix::net::UnixStream::connect(path).is_ok() {
        bail!("btd daemon is already running on {}", path.display());
    }
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(e).with_context(|| format!("cannot remove stale {}", path.display()))
        }
        _ => Ok(()),
    }
}

/// State file with the last connected audio device's address.
const LAST_FILE: &str = "last-audio-device";
/// State file with the held devices' addresses, one per line.
const HELD_FILE: &str = "held";

/// Where the daemon keeps state across restarts. `None` without a state or
/// home directory: a shared place like `/tmp` would let other users pick
/// the device that gets reconnected.
fn state_dir() -> Option<PathBuf> {
    let base = std::env::var_os("XDG_STATE_HOME")
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|h| !h.is_empty())
                .map(|h| PathBuf::from(h).join(".local/state"))
        })?;
    Some(base.join("btd"))
}

fn load_state(name: &str) -> Option<String> {
    std::fs::read_to_string(state_dir()?.join(name)).ok()
}

fn save_state(name: &str, contents: &str) {
    let Some(dir) = state_dir() else { return };
    let _ = std::fs::create_dir_all(&dir);
    let file = dir.join(name);
    if let Err(e) = std::fs::write(&file, contents) {
        warn!("cannot save {}: {e}", file.display());
    }
}

fn parse_held(contents: &str) -> HashSet<String> {
    contents
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Sorted, so the file doesn't churn between writes.
fn held_contents(held: &HashSet<String>) -> String {
    let mut addresses: Vec<_> = held.iter().map(String::as_str).collect();
    addresses.sort_unstable();
    addresses.iter().map(|a| format!("{a}\n")).collect()
}

/// Wait between reconnect attempts.
struct Backoff {
    delay: Duration,
    /// First failed attempt since the device was last reachable.
    failing_since: Option<Instant>,
}

impl Backoff {
    fn new() -> Self {
        Self {
            delay: BACKOFF_MIN,
            failing_since: None,
        }
    }

    fn reset(&mut self) {
        *self = Self::new();
    }

    /// How long to wait after an attempt at `now` that left the device
    /// without audio.
    fn failed(&mut self, now: Instant) -> Duration {
        let since = *self.failing_since.get_or_insert(now);
        if now.duration_since(since) >= SLOW_AFTER {
            return SLOW_RETRY;
        }
        let delay = self.delay;
        self.delay = (delay * 2).min(BACKOFF_MAX);
        delay
    }
}

/// Keep the last used audio device connected. Only that one device is
/// reconnected, and only while no other audio device is connected, so
/// headsets never fight over the default sink.
///
/// Failed attempts back off from `BACKOFF_MIN` to `BACKOFF_MAX`, and slow to
/// `SLOW_RETRY` after `SLOW_AFTER`; a [`Wake`] event resets the backoff and
/// brings the next attempt forward.
async fn reconnect_loop(shared: Arc<Shared>, mut wakes: mpsc::Receiver<Wake>) {
    let mut next_try = Instant::now();
    let mut backoff = Backoff::new();
    // Device events before this were most likely caused by our own attempt.
    let mut ignore_until = Instant::now();
    let mut was_off = false;
    loop {
        // Object path of the device to reconnect, if any.
        let mut target = None;
        match bluez::devices(&shared.bus).await {
            Ok(devices) => {
                let off = !bluez::powered(&shared.bus).await.unwrap_or(true);
                if off != was_off {
                    info!(
                        "Bluetooth is {}",
                        if off { "off; not reconnecting" } else { "on" }
                    );
                    was_off = off;
                }
                let last = shared.last.lock().unwrap().clone();
                if let Some(d) = devices.iter().find(|d| d.audio && d.audio_connected) {
                    if last.as_deref() != Some(&d.address) {
                        info!("last audio device is now {} ({})", d.name, d.address);
                        shared.set_last(Some(&d.address));
                    }
                    backoff.reset();
                    next_try = Instant::now();
                } else if let Some(d) = last
                    .as_ref()
                    .filter(|a| !shared.held.lock().unwrap().contains(*a))
                    .and_then(|a| devices.iter().find(|d| &d.address == a && d.paired))
                {
                    target = Some(d.path.clone());
                    if off {
                        // Connecting can't work; powering on wakes the loop.
                        backoff.reset();
                        next_try = Instant::now() + TICK;
                    } else if Instant::now() >= next_try {
                        info!("reconnecting {} ({})", d.name, d.address);
                        let result = tokio::time::timeout(
                            CONNECT_TIMEOUT,
                            bluez::connect(&shared.bus, &d.path),
                        )
                        .await;
                        let now = Instant::now();
                        let retry = backoff.failed(now);
                        match result {
                            Ok(Ok(())) => info!("reconnected {}", d.name),
                            Ok(Err(e)) => {
                                info!("{} not reachable: {e:#}; retry in {retry:?}", d.name)
                            }
                            Err(_) => info!("{} timed out; retry in {retry:?}", d.name),
                        }
                        ignore_until = now + SETTLE;
                        next_try = now + retry;
                    }
                }
            }
            Err(e) => warn!("cannot list devices: {e:#}"),
        }

        // Look again at the next tick or try, or sooner when an event says
        // so. Unrelated events (e.g. other devices during a scan) don't
        // cut the wait short.
        let wait = match target {
            Some(_) => TICK.min(next_try.saturating_duration_since(Instant::now())),
            None => TICK,
        };
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(deadline) => break,
                Some(wake) = wakes.recv() => {
                    let why = match wake {
                        Wake::System(why) => why,
                        Wake::Device { path, why, at }
                            if target.as_ref() == Some(&path) && at >= ignore_until => why,
                        Wake::Device { .. } => continue,
                    };
                    let soon = Instant::now() + SETTLE;
                    if target.is_some() && next_try > soon {
                        info!("{why}; reconnecting in {SETTLE:?}");
                        next_try = soon;
                        backoff.reset();
                        break;
                    }
                }
            }
        }
    }
}

type EventStream = ReceiverStream<Result<Reply<Event>, BtdError>>;

/// Sends progress events of a streaming call to the client.
#[derive(Clone)]
struct Progress(mpsc::Sender<Result<Reply<Event>, BtdError>>);

impl Progress {
    async fn send(&self, message: Option<String>, device: Option<Device>) {
        let event = Event { message, device };
        // A closed channel means the client went away; the work goes on.
        let _ = self
            .0
            .send(Ok(Reply::new(Some(event)).set_continues(Some(true))))
            .await;
    }

    async fn status(&self, message: impl Into<String>) {
        self.send(Some(message.into()), None).await;
    }
}

/// Run `work` in its own task and stream its progress. The final reply
/// carries the summary `work` returns, or its error.
fn stream<F, Fut>(work: F) -> EventStream
where
    F: FnOnce(Progress) -> Fut,
    Fut: Future<Output = Result<String>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(32);
    let fut = work(Progress(tx.clone()));
    tokio::spawn(async move {
        let last = match fut.await {
            Ok(message) => Ok(Reply::new(Some(Event {
                message: Some(message),
                device: None,
            }))
            .set_continues(Some(false))),
            Err(e) => Err(BtdError::from(e)),
        };
        let _ = tx.send(last).await;
    });
    ReceiverStream::new(rx)
}

/// Run `work` in its own task and reply once with its result. zlink serves
/// one plain call at a time, so a slow BlueZ call done inline would hold up
/// every other client; streaming calls are the ones it serves meanwhile.
fn deferred<T, Fut>(work: Fut) -> ReceiverStream<Result<Reply<T>, BtdError>>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        let reply = work.await.map(|v| Reply::new(Some(v)));
        let _ = tx.send(reply.map_err(BtdError::from)).await;
    });
    ReceiverStream::new(rx)
}

type StatusTx = mpsc::Sender<Result<Reply<Status>, BtdError>>;

/// Reply with the status; with `follow`, again whenever it changes.
fn status(shared: Arc<Shared>, follow: bool) -> ReceiverStream<Result<Reply<Status>, BtdError>> {
    let (tx, rx) = mpsc::channel(4);
    let changes = shared.changes.subscribe();
    let read = move || {
        let shared = shared.clone();
        async move { shared.status().await }
    };
    tokio::spawn(async move {
        if follow {
            follow_status(read, changes, tx, STATUS_SETTLE).await;
        } else {
            let reply = read().await.map(|s| Reply::new(Some(s)));
            let _ = tx.send(reply.map_err(BtdError::from)).await;
        }
    });
    ReceiverStream::new(rx)
}

/// Send the status from `read`, then read it again after each signal on
/// `changes` and send it if it differs, until the client goes away. A
/// failed read (bluetoothd not running) is skipped rather than ending the
/// stream, so a status bar picks up again once BlueZ is back.
async fn follow_status<F, Fut>(
    read: F,
    mut changes: watch::Receiver<()>,
    tx: StatusTx,
    settle: Duration,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Status>>,
{
    let mut last = None;
    loop {
        // Before reading, so a change during the read means another one.
        changes.mark_unchanged();
        match read().await {
            Ok(status) if last.as_ref() != Some(&status) => {
                let reply = Reply::new(Some(status.clone())).set_continues(Some(true));
                if tx.send(Ok(reply)).await.is_err() {
                    return;
                }
                last = Some(status);
            }
            Ok(_) => {}
            Err(e) => warn!("cannot read the status: {e:#}"),
        }
        tokio::select! {
            r = changes.changed() => if r.is_err() { return },
            () = tx.closed() => return,
        }
        tokio::time::sleep(settle).await;
    }
}

async fn connect(shared: Arc<Shared>, device: String) -> Result<Done> {
    let d = shared.find(&device, Listing::Paired).await?;
    shared.require_powered().await?;
    shared.release(&d.address);
    info!("connecting {} on request", d.name);
    tokio::time::timeout(CONNECT_TIMEOUT, bluez::connect(&shared.bus, &d.path))
        .await
        .map_err(|_| {
            anyhow!(
                "connecting {} timed out after {}s; is it on and in range?",
                d.name,
                CONNECT_TIMEOUT.as_secs()
            )
        })?
        .with_context(|| format!("connecting {} failed", d.name))?;
    Ok(Done { name: d.name })
}

/// Without a device, disconnects the only connected one.
async fn disconnect(shared: Arc<Shared>, device: Option<String>) -> Result<Done> {
    let d = match device {
        Some(device) => shared.find(&device, Listing::Paired).await?,
        None => bluez::only_connected(&shared.devices().await?)?,
    };
    if !d.connected {
        bail!("{} is not connected", d.name);
    }
    shared.hold(&d.address);
    info!("disconnecting {} on request", d.name);
    bluez::disconnect(&shared.bus, &d.path).await?;
    Ok(Done { name: d.name })
}

async fn remove(shared: Arc<Shared>, device: String) -> Result<Done> {
    let d = shared.find(&device, Listing::Paired).await?;
    info!("removing {} on request", d.name);
    remove_device(&shared, &d.path).await?;
    shared.release(&d.address);
    if shared.last.lock().unwrap().as_deref() == Some(&d.address) {
        shared.set_last(None);
    }
    Ok(Done { name: d.name })
}

/// Unless `renumber` is off, the scan numbers start from 1 again.
async fn scan(
    shared: Arc<Shared>,
    progress: Progress,
    seconds: u32,
    all: bool,
    renumber: bool,
) -> Result<String> {
    shared.require_powered().await?;
    if renumber {
        shared.numbers.lock().unwrap().new_scan();
    }
    shared.start_discovery().await?;
    let deadline = Instant::now() + Duration::from_secs(seconds.into());
    let mut shown = HashSet::new();
    let result: Result<()> = async {
        while Instant::now() < deadline {
            for mut d in shared.devices().await? {
                // Like Android: devices without a name are hidden unless asked for.
                if d.rssi.is_some()
                    && (all || d.named || d.paired)
                    && shown.insert(d.address.clone())
                {
                    // Only numbers for `btd pair`; paired devices go by
                    // their `btd list` number, which isn't shown here.
                    d.number = if d.paired {
                        0
                    } else {
                        shared.numbers.lock().unwrap().scanned(&d.address)
                    };
                    progress.send(None, Some(d)).await;
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }
    .await;
    shared.stop_discovery().await;
    result?;
    Ok(format!("{} device(s) found", shown.len()))
}

/// Scan until exactly one new headset shows up. Only headsets and
/// headphones count, so always-discoverable speakers and TV boxes nearby
/// don't get in the way.
async fn find_new_headset(shared: &Shared, progress: &Progress) -> Result<Device> {
    progress
        .status("looking for a headset in pairing mode…")
        .await;
    shared.start_discovery().await?;
    let deadline = Instant::now() + PAIR_SEARCH;
    let result = async {
        loop {
            let new: Vec<_> = shared
                .devices()
                .await?
                .into_iter()
                .filter(|d| {
                    !d.paired
                        && d.named
                        && d.rssi.is_some()
                        && matches!(d.icon.as_str(), "audio-headset" | "audio-headphones")
                })
                .collect();
            match new.len() {
                1 => return Ok(new.into_iter().next().unwrap()),
                0 if Instant::now() >= deadline => {
                    bail!(
                        "no new headset found; is it in pairing mode? \
                         For other devices use `btd scan`, then `btd pair <n>`"
                    )
                }
                0 => tokio::time::sleep(Duration::from_secs(1)).await,
                _ => bail!(
                    "several new headsets found, pick one with `btd pair <n>`: {}",
                    new.iter()
                        .map(|d| {
                            let n = shared.numbers.lock().unwrap().scanned(&d.address);
                            format!("{} ({n})", d.name)
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            }
        }
    }
    .await;
    shared.stop_discovery().await;
    result
}

async fn pair(shared: Arc<Shared>, progress: Progress, device: Option<String>) -> Result<String> {
    shared.require_powered().await?;
    let (d, purpose) = match device {
        Some(q) => (shared.find(&q, Listing::Scan).await?, PairFor::Chosen),
        None => (
            find_new_headset(&shared, &progress).await?,
            PairFor::Headset,
        ),
    };
    let proxy = bluez::device_proxy(&shared.bus, &d.path).await?;

    let uuids = if d.paired {
        progress
            .status(format!("{} is already paired", d.name))
            .await;
        proxy.uuids().await.unwrap_or_default()
    } else {
        progress
            .status(format!("pairing {} ({})…", d.name, d.address))
            .await;
        let result = pair_and_check(&shared, &progress, &proxy, &d, purpose).await;
        if let (Err(e), PairFor::Headset) = (&result, purpose) {
            // Whatever got as far as pairing must not stay paired.
            warn!("removing {}: {e:#}", d.address);
            if let Err(r) = remove_device(&shared, &d.path).await {
                bail!("{e:#}; removing it failed too: {r:#}");
            }
        }
        result?
    };

    proxy
        .set_trusted(true)
        .await
        .context("cannot trust device")?;
    shared.release(&d.address);

    if !d.connected {
        progress.status("connecting…").await;
        tokio::time::timeout(CONNECT_TIMEOUT, proxy.connect())
            .await
            .map_err(|_| anyhow!("connecting {} timed out", d.name))?
            .with_context(|| format!("connecting {} failed", d.name))?;
    }
    if uuids.iter().any(|u| bluez::is_hid(u)) {
        return Ok(format!(
            "{} paired and connected; it can act as a keyboard or mouse (HID)",
            d.name
        ));
    }
    Ok(format!("{} paired and connected", d.name))
}

/// Pair `d` and return the profiles it offers. A device picked as a headset
/// must offer audio and no input profiles.
async fn pair_and_check(
    shared: &Shared,
    progress: &Progress,
    proxy: &bluez::Device1Proxy<'_>,
    d: &Device,
    purpose: PairFor,
) -> Result<Vec<String>> {
    let window = shared
        .pair_windows
        .open_for(&d.path, Instant::now() + PAIR_TIMEOUT, purpose);
    let result = tokio::time::timeout(PAIR_TIMEOUT, proxy.pair()).await;
    drop(window);
    match result {
        Ok(r) => r.with_context(|| format!("pairing {} failed", d.name))?,
        Err(_) => bail!("pairing {} timed out", d.name),
    }
    progress.status("paired").await;
    let uuids = resolved_uuids(proxy).await;
    if purpose == PairFor::Headset {
        bluez::headset_ok(&uuids).with_context(|| {
            format!(
                "{} ({}) is not a headset, so it was not kept",
                d.name, d.address
            )
        })?;
    }
    Ok(uuids)
}

/// The device's profiles once BlueZ has looked them up after pairing, or
/// what it knows after [`SERVICES_TIMEOUT`].
async fn resolved_uuids(proxy: &bluez::Device1Proxy<'_>) -> Vec<String> {
    let deadline = Instant::now() + SERVICES_TIMEOUT;
    while !proxy.services_resolved().await.unwrap_or(false) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    proxy.uuids().await.unwrap_or_default()
}

async fn remove_device(shared: &Shared, path: &str) -> Result<()> {
    let path = ObjectPath::try_from(path)?;
    bluez::adapter(&shared.bus)
        .await?
        .remove_device(&path)
        .await?;
    Ok(())
}

/// Set the adapter's power if `on` is given, and report it.
async fn power(shared: Arc<Shared>, on: Option<bool>) -> Result<Power> {
    let Some(on) = on else {
        return Ok(Power {
            powered: bluez::powered(&shared.bus).await?,
        });
    };
    let adapter = bluez::adapter(&shared.bus).await?;
    if on {
        power_on(&adapter).await?;
    } else {
        info!("powering off on request");
        adapter
            .set_powered(false)
            .await
            .context("cannot power off")?;
    }
    Ok(Power { powered: on })
}

/// Lift a soft rfkill block if there is one, then power on. BlueZ replies
/// once the adapter is up.
async fn power_on(adapter: &bluez::Adapter1Proxy<'_>) -> Result<()> {
    let block = rfkill::bluetooth();
    if block.hard {
        bail!("Bluetooth is blocked by a hardware switch or key");
    }
    if block.soft {
        if let Err(e) = rfkill::unblock() {
            info!("cannot unblock Bluetooth: {e}");
            bail!("Bluetooth is blocked by rfkill; run \"rfkill unblock bluetooth\"");
        }
        info!("unblocked Bluetooth in rfkill");
    }
    info!("powering on on request");
    // BlueZ may still see the adapter blocked right after unblocking.
    let deadline = Instant::now() + UNBLOCK_TIMEOUT;
    loop {
        match adapter.set_powered(true).await {
            Ok(()) => return Ok(()),
            Err(_) if block.soft && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => return Err(e).context("cannot power on"),
        }
    }
}

/// Replace BlueZ's NotReady, which it gives while the adapter is off (it
/// may go off after [`Shared::require_powered`]), with [`OFF`].
fn explain_off(e: anyhow::Error) -> anyhow::Error {
    if bluez::is_not_ready(&e) {
        anyhow!(OFF)
    } else {
        e
    }
}

#[derive(Service)]
#[zlink(vendor = "theorycorner", product = "btd", version = env!("CARGO_PKG_VERSION"))]
struct BtdService(Btd);

struct Btd(Arc<Shared>);

#[interface("com.theorycorner.Btd")]
impl Btd {
    async fn list(&mut self) -> Result<DeviceList, BtdError> {
        Ok(DeviceList {
            devices: self.0.devices().await?,
        })
    }

    // Connect, Disconnect and Remove wait on BlueZ, so they run like the
    // streaming calls (see [`deferred`]) but send a single reply.
    #[zlink(more)]
    async fn connect(
        &mut self,
        more: bool,
        device: String,
    ) -> impl Stream<Item = Result<Reply<Done>, BtdError>> {
        let _ = more;
        let shared = self.0.clone();
        deferred(async move { connect(shared, device).await.map_err(explain_off) })
    }

    /// Without a device, disconnects the only connected one.
    #[zlink(more)]
    async fn disconnect(
        &mut self,
        more: bool,
        device: Option<String>,
    ) -> impl Stream<Item = Result<Reply<Done>, BtdError>> {
        let _ = more;
        deferred(disconnect(self.0.clone(), device))
    }

    /// Unpair a device and forget it.
    #[zlink(more)]
    async fn remove(
        &mut self,
        more: bool,
        device: String,
    ) -> impl Stream<Item = Result<Reply<Done>, BtdError>> {
        let _ = more;
        deferred(remove(self.0.clone(), device))
    }

    /// The adapter's power; with `on`, turns it on or off first. Turning
    /// it on lifts a soft rfkill block where the user may.
    #[zlink(more)]
    async fn power(
        &mut self,
        more: bool,
        on: Option<bool>,
    ) -> impl Stream<Item = Result<Reply<Power>, BtdError>> {
        let _ = more;
        deferred(power(self.0.clone(), on))
    }

    /// Whether the adapter is powered and which devices are connected. With
    /// `follow`, another reply comes whenever that changes, until the
    /// client hangs up.
    #[zlink(more)]
    async fn status(
        &mut self,
        more: bool,
        follow: bool,
    ) -> impl Stream<Item = Result<Reply<Status>, BtdError>> {
        status(self.0.clone(), follow && more)
    }

    /// Discover devices for `seconds`, streaming each one as it is found.
    /// Devices without a name are left out unless `all` is set. With
    /// `renumber`, unpaired devices are numbered from 1 again; otherwise
    /// earlier scan numbers stay valid.
    #[zlink(more)]
    async fn scan(
        &mut self,
        more: bool,
        seconds: u32,
        all: bool,
        renumber: bool,
    ) -> impl Stream<Item = Result<Reply<Event>, BtdError>> {
        let _ = more;
        let shared = self.0.clone();
        stream(move |p| async move {
            scan(shared, p, seconds.clamp(1, 120), all, renumber)
                .await
                .map_err(explain_off)
        })
    }

    /// Pair, trust and connect a device. Without one, waits for exactly one
    /// new headset in pairing mode.
    #[zlink(more)]
    async fn pair(
        &mut self,
        more: bool,
        device: Option<String>,
    ) -> impl Stream<Item = Result<Reply<Event>, BtdError>> {
        let _ = more;
        let shared = self.0.clone();
        stream(move |p| async move { pair(shared, p, device).await.map_err(explain_off) })
    }
}

#[cfg(test)]
mod tests {
    use zlink::proxy;

    use super::*;

    const X: &str = "/org/bluez/hci0/dev_B8_20_8E_B8_F4_54";
    const Y: &str = "/org/bluez/hci0/dev_00_11_22_33_44_55";

    #[test]
    fn backoff_doubles_up_to_the_cap() {
        let mut backoff = Backoff::new();
        let now = Instant::now();
        let waits: Vec<_> = (0..5).map(|_| backoff.failed(now).as_secs()).collect();
        assert_eq!(waits, [15, 30, 60, 60, 60]);
    }

    #[test]
    fn backoff_slows_down_after_hours_of_failures() {
        let mut backoff = Backoff::new();
        let start = Instant::now();
        assert_eq!(backoff.failed(start), BACKOFF_MIN);
        assert_eq!(backoff.failed(start + SLOW_AFTER / 2), BACKOFF_MIN * 2);
        assert_eq!(backoff.failed(start + SLOW_AFTER), SLOW_RETRY);
        assert_eq!(backoff.failed(start + SLOW_AFTER * 2), SLOW_RETRY);
    }

    #[test]
    fn reset_restarts_the_fast_cycle() {
        let mut backoff = Backoff::new();
        let start = Instant::now();
        backoff.failed(start);
        backoff.failed(start + SLOW_AFTER);
        backoff.reset();
        assert_eq!(backoff.failed(start + SLOW_AFTER * 2), BACKOFF_MIN);
        assert_eq!(backoff.failed(start + SLOW_AFTER * 3), SLOW_RETRY);
    }

    #[test]
    fn window_accepts_only_the_device_being_paired() {
        let windows = PairWindows::default();
        let now = Instant::now();
        assert_eq!(windows.open(X, now), None);
        let window = windows.open_for(X, now + PAIR_TIMEOUT, PairFor::Chosen);
        assert_eq!(windows.open(X, now), Some(PairFor::Chosen));
        assert_eq!(windows.open(Y, now), None);
        drop(window);
        assert_eq!(windows.open(X, now), None);
    }

    #[test]
    fn window_closes_at_its_deadline() {
        let windows = PairWindows::default();
        let now = Instant::now();
        let _window = windows.open_for(X, now + PAIR_TIMEOUT, PairFor::Chosen);
        assert_eq!(windows.open(X, now + PAIR_TIMEOUT), None);
    }

    #[test]
    fn overlapping_windows_are_independent() {
        let windows = PairWindows::default();
        let now = Instant::now();
        let x = windows.open_for(X, now + PAIR_TIMEOUT, PairFor::Chosen);
        let y = windows.open_for(Y, now + PAIR_TIMEOUT, PairFor::Chosen);
        let x_again = windows.open_for(X, now + PAIR_TIMEOUT, PairFor::Chosen);
        drop(y);
        assert!(windows.open(X, now).is_some());
        assert!(windows.open(Y, now).is_none());
        drop(x);
        assert!(windows.open(X, now).is_some());
        drop(x_again);
        assert!(windows.open(X, now).is_none());
    }

    #[test]
    fn headset_window_wins_over_a_chosen_one() {
        let windows = PairWindows::default();
        let now = Instant::now();
        let _chosen = windows.open_for(X, now + PAIR_TIMEOUT, PairFor::Chosen);
        let headset = windows.open_for(X, now + PAIR_TIMEOUT, PairFor::Headset);
        assert_eq!(windows.open(X, now), Some(PairFor::Headset));
        drop(headset);
        assert_eq!(windows.open(X, now), Some(PairFor::Chosen));
    }

    #[derive(Service)]
    #[zlink(vendor = "theorycorner", product = "btd-test", version = "0")]
    struct TestService(Test);

    /// `Slow` only returns once `gate` is notified.
    struct Test {
        gate: Arc<tokio::sync::Notify>,
    }

    #[interface("com.theorycorner.Btd")]
    impl Test {
        #[zlink(more)]
        async fn slow(&mut self, more: bool) -> impl Stream<Item = Result<Reply<Done>, BtdError>> {
            let _ = more;
            let gate = self.gate.clone();
            deferred(async move {
                gate.notified().await;
                Ok(Done {
                    name: "slow".into(),
                })
            })
        }

        async fn fast(&mut self) -> Result<Done, BtdError> {
            Ok(Done {
                name: "fast".into(),
            })
        }
    }

    #[proxy("com.theorycorner.Btd")]
    trait TestProxy {
        async fn slow(&mut self) -> zlink::Result<Result<Done, BtdError>>;
        async fn fast(&mut self) -> zlink::Result<Result<Done, BtdError>>;
    }

    /// A deferred call, made as a plain call like the CLI does, doesn't
    /// hold up the calls of other clients.
    #[tokio::test]
    async fn deferred_call_does_not_block_others() {
        let path = std::env::temp_dir().join(format!("btd-test-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let gate = Arc::new(tokio::sync::Notify::new());
        let server = Server::new(
            unix::bind(&path).unwrap(),
            TestService(Test { gate: gate.clone() }),
        );
        // The server isn't `Send`, so it runs next to the clients.
        let clients = async {
            let mut a = unix::connect(&path).await.unwrap();
            let slow = tokio::spawn(async move { a.slow().await.unwrap().unwrap().name });
            tokio::time::sleep(Duration::from_millis(100)).await;

            let mut b = unix::connect(&path).await.unwrap();
            let fast = tokio::time::timeout(Duration::from_secs(2), b.fast())
                .await
                .expect("fast call blocked by the slow one");
            assert_eq!(fast.unwrap().unwrap().name, "fast");
            assert!(!slow.is_finished());

            gate.notify_one();
            assert_eq!(slow.await.unwrap(), "slow");
            // The connection takes plain calls again after the deferred reply.
            assert_eq!(b.fast().await.unwrap().unwrap().name, "fast");
        };
        tokio::select! {
            r = server.run() => panic!("server stopped: {:?}", r.err()),
            () = clients => (),
        }
        let _ = std::fs::remove_file(&path);
    }

    fn powered(connected: &[&str]) -> Status {
        Status {
            powered: true,
            connected: connected
                .iter()
                .map(|name| Connected {
                    name: (*name).into(),
                    address: String::new(),
                    audio: true,
                })
                .collect(),
        }
    }

    /// Only changes reach the client, and a failed read doesn't end the
    /// stream.
    #[tokio::test]
    async fn follow_sends_the_status_when_it_changes() {
        let reads = Arc::new(Mutex::new(vec![
            Ok(powered(&[])),
            Ok(powered(&[])),
            Err(anyhow!("bluetoothd is gone")),
            Ok(powered(&["RB-M600"])),
            Ok(Status {
                powered: false,
                connected: vec![],
            }),
        ]));
        let (read_tx, mut read_rx) = mpsc::unbounded_channel();
        let read = move || {
            let next = reads.lock().unwrap().remove(0);
            let _ = read_tx.send(());
            async move { next }
        };
        let changes = watch::Sender::new(());
        let (tx, mut rx) = mpsc::channel(4);
        let task = tokio::spawn(follow_status(read, changes.subscribe(), tx, Duration::ZERO));
        let mut next = async || {
            let reply = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("no status sent")
                .unwrap()
                .unwrap();
            assert_eq!(reply.continues(), Some(true));
            reply.into_parameters().unwrap()
        };

        assert_eq!(next().await, powered(&[]));
        // The same status again, then a failed read: nothing is sent.
        read_rx.recv().await;
        for _ in 0..2 {
            changes.send_replace(());
            read_rx.recv().await;
        }
        changes.send_replace(());
        assert_eq!(next().await, powered(&["RB-M600"]));
        changes.send_replace(());
        assert_eq!(next().await.line(), "off");

        drop(rx);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("follow kept running after the client left")
            .unwrap();
    }

    fn dev(address: &str, name: &str, paired: bool, named: bool) -> Device {
        Device {
            number: 0,
            address: address.into(),
            name: name.into(),
            named,
            paired,
            trusted: false,
            connected: false,
            audio_connected: false,
            audio: false,
            icon: String::new(),
            rssi: None,
            battery: None,
            path: String::new(),
        }
    }

    fn order(devices: &[Device]) -> Vec<(u32, &str)> {
        devices
            .iter()
            .map(|d| (d.number, d.address.as_str()))
            .collect()
    }

    fn numbered(numbers: &mut Numbers, mut all: Vec<Device>) -> Vec<Device> {
        numbers.assign(&mut all);
        all
    }

    #[test]
    fn numbering_puts_paired_first_by_name() {
        let all = vec![
            dev("U1", "Speaker", false, true),
            dev("P2", "zeta", true, true),
            dev("P-anon", "(no name)", true, false),
            dev("P1", "Alpha", true, true),
        ];
        let all = numbered(&mut Numbers::default(), all);
        assert_eq!(
            order(&all),
            [(1, "P1"), (2, "P2"), (3, "P-anon"), (0, "U1")]
        );
    }

    #[test]
    fn paired_numbers_stay_small_and_fixed() {
        let mut numbers = Numbers::default();
        let paired = |a: &str, name: &str| dev(a, name, true, true);
        numbered(
            &mut numbers,
            vec![
                paired("B", "Bose"),
                paired("S", "Sony"),
                paired("M", "Mouse"),
            ],
        );
        // A newly paired device gets the next number; the others keep theirs
        // although "Anker" sorts first by name.
        let all = numbered(
            &mut numbers,
            vec![
                paired("B", "Bose"),
                paired("S", "Sony"),
                paired("M", "Mouse"),
                paired("A", "Anker"),
            ],
        );
        assert_eq!(order(&all), [(1, "B"), (2, "M"), (3, "S"), (4, "A")]);

        // Removing one frees its number for the next pairing.
        numbered(
            &mut numbers,
            vec![
                paired("B", "Bose"),
                paired("S", "Sony"),
                paired("A", "Anker"),
            ],
        );
        let all = numbered(
            &mut numbers,
            vec![
                paired("B", "Bose"),
                paired("S", "Sony"),
                paired("A", "Anker"),
                paired("N", "New"),
            ],
        );
        assert_eq!(order(&all), [(1, "B"), (2, "N"), (3, "S"), (4, "A")]);
    }

    #[test]
    fn scan_numbers_are_apart_from_paired_ones() {
        let mut numbers = Numbers::default();
        let all = numbered(
            &mut numbers,
            vec![
                dev("P", "Paired", true, true),
                dev("H", "Headset", false, true),
            ],
        );
        assert_eq!(numbers.scanned("H"), 1);
        assert_eq!(
            numbers.find(&all, "1", Listing::Paired).unwrap().address,
            "P"
        );
        assert_eq!(numbers.find(&all, "1", Listing::Scan).unwrap().address, "H");
        let err = numbers
            .find(&all, "2", Listing::Paired)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no paired device number 2"), "{err}");
    }

    #[test]
    fn scan_numbers_stay_until_the_next_scan() {
        let mut numbers = Numbers::default();
        assert_eq!(numbers.scanned("A"), 1);
        assert_eq!(numbers.scanned("B"), 2);
        assert_eq!(numbers.scanned("A"), 1);
        // A scan that doesn't renumber (the rofi menu) only adds.
        assert_eq!(numbers.scanned("C"), 3);
        numbers.new_scan();
        assert_eq!(numbers.scanned("C"), 1);
    }

    #[test]
    fn scan_number_of_a_gone_device_fails() {
        let mut numbers = Numbers::default();
        numbers.scanned("AA:00");
        numbers.scanned("BB:00");
        // BlueZ dropped the headset; 1 must not match the speaker.
        let all = numbered(&mut numbers, vec![dev("BB:00", "Speaker", false, true)]);
        let err = numbers
            .find(&all, "1", Listing::Scan)
            .unwrap_err()
            .to_string();
        assert!(err.contains("device 1 (AA:00) is gone"), "{err}");
        assert_eq!(
            numbers.find(&all, "2", Listing::Scan).unwrap().address,
            "BB:00"
        );
        let err = numbers
            .find(&all, "3", Listing::Scan)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("no device number 3 in the last `btd scan`"),
            "{err}"
        );
        let err = numbers
            .find(&all, "0", Listing::Scan)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no device number 0"), "{err}");
        assert_eq!(
            numbers
                .find(&all, "speaker", Listing::Scan)
                .unwrap()
                .address,
            "BB:00"
        );
    }

    #[test]
    fn a_scanned_device_that_got_paired_keeps_its_scan_number() {
        let mut numbers = Numbers::default();
        numbers.scanned("H");
        let all = numbered(&mut numbers, vec![dev("H", "Headset", true, true)]);
        let d = numbers.find(&all, "1", Listing::Scan).unwrap();
        assert!(d.paired && d.address == "H");
    }

    #[test]
    fn number_wins_over_name() {
        // "1" is also a substring of "Buds 1", but numbers are tried first.
        let mut numbers = Numbers::default();
        let all = numbered(
            &mut numbers,
            vec![
                dev("A", "Alpha", true, true),
                dev("B", "Buds 1", true, true),
            ],
        );
        assert_eq!(
            numbers.find(&all, "1", Listing::Paired).unwrap().address,
            "A"
        );
    }

    /// A live socket is left alone; a dead one (from a crash) is cleared.
    #[test]
    fn claim_socket_spares_a_running_daemon() {
        let path = std::env::temp_dir().join(format!("btd-claim-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        claim_socket(&path).unwrap();

        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let err = claim_socket(&path).unwrap_err();
        assert!(err.to_string().contains("already running"), "{err}");
        assert!(path.exists());

        drop(listener);
        claim_socket(&path).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn held_file_round_trips() {
        let held: HashSet<String> = ["B0:00:00:00:00:02", "A0:00:00:00:00:01"]
            .map(String::from)
            .into();
        let contents = held_contents(&held);
        assert_eq!(contents, "A0:00:00:00:00:01\nB0:00:00:00:00:02\n");
        assert_eq!(parse_held(&contents), held);
        assert!(parse_held(&held_contents(&HashSet::new())).is_empty());
        assert_eq!(parse_held(" A0:00:00:00:00:01 \r\n\n").len(), 1);
    }
}
