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
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{info, warn};
use zbus::{Connection, ObjectPath};
use zlink::{Reply, Server, Service, interface, tokio::unix};

use crate::{
    agent, audio,
    bluez::{self, Device},
    ipc::{self, BtdError, DeviceList, Done, Event},
    wake::{self, Wake},
};

const TICK: Duration = Duration::from_secs(10);
const BACKOFF_MIN: Duration = Duration::from_secs(15);
/// Polling cap for devices that give no sign when they come back; most are
/// picked up sooner through [`wake`] events.
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// Wait after a wake-up event before connecting, so a headset that is
/// connecting itself can bring up audio without btd getting in the way.
/// Device events this soon after an attempt are taken as caused by it.
const SETTLE: Duration = Duration::from_secs(3);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const PAIR_TIMEOUT: Duration = Duration::from_secs(60);
/// How long `btd pair` without a device waits for a new headset to show up.
const PAIR_SEARCH: Duration = Duration::from_secs(30);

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
}

impl Shared {
    /// Whether a running `btd pair` is pairing the device at `path`.
    pub fn pair_window_open(&self, path: &str) -> bool {
        self.pair_windows.open(path, Instant::now())
    }

    /// All devices, numbered (see [`Numbers`]): paired ones first.
    async fn devices(&self) -> Result<Vec<Device>> {
        let mut all = bluez::devices(&self.bus).await?;
        self.numbers.lock().unwrap().assign(&mut all);
        Ok(all)
    }

    /// Find a device by address, number or name; see [`Numbers::find`].
    async fn find(&self, query: &str) -> Result<Device> {
        let all = self.devices().await?;
        self.numbers.lock().unwrap().find(&all, query)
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

/// Pairing windows of the `btd pair` calls currently running, each for one
/// device, so overlapping calls don't close each other's window.
#[derive(Default)]
struct PairWindows {
    next: Mutex<u64>,
    open: Mutex<Vec<(u64, String, Instant)>>,
}

impl PairWindows {
    /// Accept pairing from the device at `path` until `until` or until the
    /// returned guard is dropped, whichever comes first.
    fn open_for(&self, path: &str, until: Instant) -> PairWindow<'_> {
        let id = {
            let mut next = self.next.lock().unwrap();
            *next += 1;
            *next
        };
        self.open.lock().unwrap().push((id, path.to_owned(), until));
        PairWindow { windows: self, id }
    }

    fn open(&self, path: &str, now: Instant) -> bool {
        self.open
            .lock()
            .unwrap()
            .iter()
            .any(|(_, p, until)| p == path && now < *until)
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
            .retain(|(id, _, _)| *id != self.id);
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
        async move {
            if let Err(e) = wake::watch(bus, wake_tx).await {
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

/// Device numbers for `btd list`, `btd scan` and the commands that take one.
/// A number stays with its address for the daemon's lifetime and is never
/// given to another device, so a number shown earlier can't point at a
/// different device after BlueZ drops one or another scan runs.
#[derive(Default)]
struct Numbers {
    by_address: HashMap<String, u32>,
}

impl Numbers {
    /// Number `devices` and sort them: paired ones first, unnamed ones last
    /// within each group, then by number. Devices seen for the first time
    /// get the next numbers in that order, by name, so at startup the paired
    /// ones get the low numbers and a scan numbers devices as it finds them.
    fn assign(&mut self, devices: &mut [Device]) {
        let known = &self.by_address;
        devices.sort_by_cached_key(|d| {
            (
                !d.paired,
                !d.named,
                known.get(&d.address).copied().unwrap_or(u32::MAX),
                d.name.to_lowercase(),
            )
        });
        for d in devices.iter_mut() {
            let next = self.by_address.len() as u32 + 1;
            d.number = *self.by_address.entry(d.address.clone()).or_insert(next);
        }
        devices.sort_by_key(|d| (!d.paired, !d.named, d.number));
    }

    /// Like [`bluez::find`], but a number whose device BlueZ no longer knows
    /// fails as gone instead of as unknown. `devices` must come from
    /// [`Numbers::assign`].
    fn find(&self, devices: &[Device], query: &str) -> Result<Device> {
        if let Ok(n) = query.parse::<u32>()
            && !devices.iter().any(|d| d.number == n)
            && let Some((address, _)) = self.by_address.iter().find(|(_, m)| **m == n)
        {
            bail!("device {n} ({address}) is gone; run `btd scan` again");
        }
        bluez::find(devices, query)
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

/// Keep the last used audio device connected. Only that one device is
/// reconnected, and only while no other audio device is connected, so
/// headsets never fight over the default sink.
///
/// Failed attempts back off from `BACKOFF_MIN` to `BACKOFF_MAX`; a [`Wake`]
/// event resets the backoff and brings the next attempt forward.
async fn reconnect_loop(shared: Arc<Shared>, mut wakes: mpsc::Receiver<Wake>) {
    let mut next_try = Instant::now();
    let mut delay = BACKOFF_MIN;
    // Device events before this were most likely caused by our own attempt.
    let mut ignore_until = Instant::now();
    loop {
        // Object path of the device to reconnect, if any.
        let mut target = None;
        match bluez::devices(&shared.bus).await {
            Ok(devices) => {
                let last = shared.last.lock().unwrap().clone();
                if let Some(d) = devices.iter().find(|d| d.audio && d.audio_connected) {
                    if last.as_deref() != Some(&d.address) {
                        info!("last audio device is now {} ({})", d.name, d.address);
                        shared.set_last(Some(&d.address));
                    }
                    delay = BACKOFF_MIN;
                    next_try = Instant::now();
                } else if let Some(d) = last
                    .as_ref()
                    .filter(|a| !shared.held.lock().unwrap().contains(*a))
                    .and_then(|a| devices.iter().find(|d| &d.address == a && d.paired))
                {
                    target = Some(d.path.clone());
                    if Instant::now() >= next_try {
                        info!("reconnecting {} ({})", d.name, d.address);
                        match tokio::time::timeout(
                            CONNECT_TIMEOUT,
                            bluez::connect(&shared.bus, &d.path),
                        )
                        .await
                        {
                            Ok(Ok(())) => info!("reconnected {}", d.name),
                            Ok(Err(e)) => {
                                info!("{} not reachable: {e:#}; retry in {delay:?}", d.name)
                            }
                            Err(_) => info!("{} timed out; retry in {delay:?}", d.name),
                        }
                        ignore_until = Instant::now() + SETTLE;
                        next_try = Instant::now() + delay;
                        delay = (delay * 2).min(BACKOFF_MAX);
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
                        delay = BACKOFF_MIN;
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

async fn connect(shared: Arc<Shared>, device: String) -> Result<Done> {
    let d = shared.find(&device).await?;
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
        Some(device) => shared.find(&device).await?,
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
    let d = shared.find(&device).await?;
    info!("removing {} on request", d.name);
    let path = ObjectPath::try_from(d.path.as_str())?;
    bluez::adapter(&shared.bus)
        .await?
        .remove_device(&path)
        .await?;
    shared.release(&d.address);
    if shared.last.lock().unwrap().as_deref() == Some(&d.address) {
        shared.set_last(None);
    }
    Ok(Done { name: d.name })
}

async fn scan(shared: Arc<Shared>, progress: Progress, seconds: u32, all: bool) -> Result<String> {
    shared.start_discovery().await?;
    let deadline = Instant::now() + Duration::from_secs(seconds.into());
    let mut shown = HashSet::new();
    let result: Result<()> = async {
        while Instant::now() < deadline {
            for d in shared.devices().await? {
                // Like Android: devices without a name are hidden unless asked for.
                if d.rssi.is_some()
                    && (all || d.named || d.paired)
                    && shown.insert(d.address.clone())
                {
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
                    "several new headsets found, pick one: {}",
                    new.iter()
                        .map(|d| format!("{} ({})", d.name, d.number))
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
    let d = match device {
        Some(q) => shared.find(&q).await?,
        None => find_new_headset(&shared, &progress).await?,
    };
    let proxy = bluez::device_proxy(&shared.bus, &d.path).await?;

    if d.paired {
        progress
            .status(format!("{} is already paired", d.name))
            .await;
    } else {
        progress
            .status(format!("pairing {} ({})…", d.name, d.address))
            .await;
        let window = shared
            .pair_windows
            .open_for(&d.path, Instant::now() + PAIR_TIMEOUT);
        let result = tokio::time::timeout(PAIR_TIMEOUT, proxy.pair()).await;
        drop(window);
        match result {
            Ok(r) => r.with_context(|| format!("pairing {} failed", d.name))?,
            Err(_) => bail!("pairing {} timed out", d.name),
        }
        progress.status("paired").await;
    }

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
    Ok(format!("{} paired and connected", d.name))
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
        deferred(connect(self.0.clone(), device))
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

    /// Discover devices for `seconds`, streaming each one as it is found.
    /// Devices without a name are left out unless `all` is set.
    #[zlink(more)]
    async fn scan(
        &mut self,
        more: bool,
        seconds: u32,
        all: bool,
    ) -> impl Stream<Item = Result<Reply<Event>, BtdError>> {
        let _ = more;
        let shared = self.0.clone();
        stream(move |p| scan(shared, p, seconds.clamp(1, 120), all))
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
        stream(move |p| pair(shared, p, device))
    }
}

#[cfg(test)]
mod tests {
    use zlink::proxy;

    use super::*;

    const X: &str = "/org/bluez/hci0/dev_B8_20_8E_B8_F4_54";
    const Y: &str = "/org/bluez/hci0/dev_00_11_22_33_44_55";

    #[test]
    fn window_accepts_only_the_device_being_paired() {
        let windows = PairWindows::default();
        let now = Instant::now();
        assert!(!windows.open(X, now));
        let window = windows.open_for(X, now + PAIR_TIMEOUT);
        assert!(windows.open(X, now));
        assert!(!windows.open(Y, now));
        drop(window);
        assert!(!windows.open(X, now));
    }

    #[test]
    fn window_closes_at_its_deadline() {
        let windows = PairWindows::default();
        let now = Instant::now();
        let _window = windows.open_for(X, now + PAIR_TIMEOUT);
        assert!(!windows.open(X, now + PAIR_TIMEOUT));
    }

    #[test]
    fn overlapping_windows_are_independent() {
        let windows = PairWindows::default();
        let now = Instant::now();
        let x = windows.open_for(X, now + PAIR_TIMEOUT);
        let y = windows.open_for(Y, now + PAIR_TIMEOUT);
        let x_again = windows.open_for(X, now + PAIR_TIMEOUT);
        drop(y);
        assert!(windows.open(X, now));
        assert!(!windows.open(Y, now));
        drop(x);
        assert!(windows.open(X, now));
        drop(x_again);
        assert!(!windows.open(X, now));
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
            dev("P1", "Alpha", true, true),
        ];
        let all = numbered(&mut Numbers::default(), all);
        assert_eq!(order(&all), [(1, "P1"), (2, "P2"), (3, "U1")]);
    }

    #[test]
    fn numbering_puts_unnamed_last_in_each_group() {
        let all = vec![
            dev("U-anon", "(no name)", false, false),
            dev("U-named", "Headset", false, true),
            dev("P-anon", "(no name)", true, false),
            dev("P-named", "Mouse", true, true),
        ];
        let all = numbered(&mut Numbers::default(), all);
        assert_eq!(
            order(&all),
            [(1, "P-named"), (2, "P-anon"), (3, "U-named"), (4, "U-anon")]
        );
    }

    #[test]
    fn numbers_stay_when_devices_come_and_go() {
        let mut numbers = Numbers::default();
        let first = numbered(
            &mut numbers,
            vec![
                dev("P", "Paired", true, true),
                dev("A", "Aardvark", false, true),
            ],
        );
        assert_eq!(order(&first), [(1, "P"), (2, "A")]);

        // A later scan finds more; the earlier numbers don't move.
        let more = numbered(
            &mut numbers,
            vec![
                dev("C", "Cat", false, true),
                dev("A", "Aardvark", false, true),
                dev("B", "Bee", false, true),
                dev("P", "Paired", true, true),
            ],
        );
        assert_eq!(order(&more), [(1, "P"), (2, "A"), (3, "B"), (4, "C")]);

        // BlueZ drops A and B; C keeps its number and theirs aren't reused.
        let later = numbered(
            &mut numbers,
            vec![
                dev("C", "Cat", false, true),
                dev("D", "Dog", false, true),
                dev("P", "Paired", true, true),
            ],
        );
        assert_eq!(order(&later), [(1, "P"), (4, "C"), (5, "D")]);

        // A comes back under its old number.
        let back = numbered(&mut numbers, vec![dev("A", "Aardvark", false, true)]);
        assert_eq!(order(&back), [(2, "A")]);
    }

    #[test]
    fn pairing_keeps_the_number() {
        let mut numbers = Numbers::default();
        numbered(
            &mut numbers,
            vec![dev("P", "Paired", true, true), dev("U", "New", false, true)],
        );
        let all = numbered(
            &mut numbers,
            vec![dev("U", "New", true, true), dev("P", "Paired", true, true)],
        );
        assert_eq!(order(&all), [(1, "P"), (2, "U")]);
    }

    #[test]
    fn find_by_number_of_a_gone_device_fails() {
        let mut numbers = Numbers::default();
        numbered(
            &mut numbers,
            vec![
                dev("AA:00", "Headset", false, true),
                dev("BB:00", "Speaker", false, true),
            ],
        );
        // BlueZ dropped the headset; 1 must not match the speaker.
        let all = numbered(&mut numbers, vec![dev("BB:00", "Speaker", false, true)]);
        let err = numbers.find(&all, "1").unwrap_err().to_string();
        assert!(err.contains("device 1 (AA:00) is gone"), "{err}");
        assert_eq!(numbers.find(&all, "2").unwrap().address, "BB:00");
        let err = numbers.find(&all, "3").unwrap_err().to_string();
        assert!(err.contains("no device number 3"), "{err}");
        assert_eq!(numbers.find(&all, "speaker").unwrap().address, "BB:00");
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
