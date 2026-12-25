mod agent;
mod audio;
mod bluez;
mod daemon;
mod ipc;
mod menu;
mod notify;
mod rfkill;
mod wake;

use anyhow::{Context, Result, anyhow};
use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use clap_complete::Shell;
use futures_util::{Stream, StreamExt, pin_mut};
use tracing_subscriber::{EnvFilter, prelude::*};
use zlink::tokio::unix;

use bluez::Device;
use ipc::{BtdError, BtdProxy, Event, Status};
use notify::Notifier;

/// How often `btd status --follow` tries to reach the daemon again.
const FOLLOW_RETRY: std::time::Duration = std::time::Duration::from_secs(3);

#[derive(Parser)]
#[command(version, about = "Bluetooth manager for BlueZ + PipeWire")]
struct Cli {
    /// Report progress and results as desktop notifications instead of
    /// printing them (for key bindings and the rofi menu).
    #[arg(long, global = true)]
    notify: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the background daemon (reconnects, audio switching, pairing).
    Daemon,
    /// List known devices, paired ones first.
    List {
        /// Also show devices that don't broadcast a name.
        #[arg(short, long)]
        all: bool,
    },
    /// Look for nearby devices and show them as they are found.
    Scan {
        /// How long to scan, 1 to 120 seconds.
        #[arg(short, long, default_value_t = 15, value_parser = clap::value_parser!(u32).range(1..=120))]
        seconds: u32,
        /// Also show devices that don't broadcast a name.
        #[arg(short, long)]
        all: bool,
    },
    /// Pair, trust and connect a device by number from `btd scan`, name or
    /// address. Without one, pairs the single new headset that is in
    /// pairing mode.
    Pair { device: Option<String> },
    /// Unpair a device by number from `btd list`, name or address.
    Remove { device: String },
    /// Connect a device by number from `btd list`, name or address.
    Connect { device: String },
    /// Disconnect a device by number, name or address; defaults to the only
    /// connected device.
    Disconnect { device: Option<String> },
    /// Turn Bluetooth on or off; without an argument, print whether it is
    /// on. Turning it on also lifts a soft rfkill block where allowed.
    Power {
        #[arg(value_enum)]
        state: Option<PowerState>,
    },
    /// One line for status bars: the connected devices, nothing if none,
    /// `off` if the adapter is off.
    Status {
        /// Print JSON instead.
        #[arg(short, long)]
        json: bool,
        /// Keep running and print again whenever the status changes.
        #[arg(short, long)]
        follow: bool,
    },
    /// rofi script mode: rofi -show btd -modi "btd:btd menu" -show-icons
    Menu {
        /// The entry rofi passes back; btd uses $ROFI_INFO instead.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        _selection: Vec<String>,
    },
    /// Print a shell completion script (used when packaging).
    #[command(hide = true)]
    Completions { shell: Shell },
    /// Print the man page (used when packaging).
    #[command(hide = true)]
    Man,
}

#[derive(Clone, Copy, ValueEnum)]
enum PowerState {
    On,
    Off,
    Toggle,
}

/// Where command output goes: the terminal, or one notification bubble.
struct Output(Option<Notifier>);

impl Output {
    /// Best effort: a failed notification falls back to stderr and never
    /// stops the command (there may be no notification daemon at all).
    async fn say(&mut self, message: &str) {
        self.show(message, false).await;
    }

    async fn show(&mut self, message: &str, error: bool) {
        match &mut self.0 {
            Some(n) => {
                if let Err(e) = n.show(message, error).await {
                    eprintln!("btd: cannot show notification: {e:#}");
                    eprintln!("{message}");
                }
            }
            None if error => eprintln!("{message}"),
            None => println!("{message}"),
        }
    }

    async fn device(&mut self, d: &Device) {
        if self.0.is_none() {
            print_device(d);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if !cli.notify {
        return run(cli.command, &mut Output(None)).await;
    }
    let notifier = Notifier::new()
        .await
        .inspect_err(|e| eprintln!("btd: cannot show notifications: {e:#}"))
        .ok();
    let mut out = Output(notifier);
    if let Err(e) = run(cli.command, &mut out).await {
        out.show(&format!("{e:#}"), true).await;
        std::process::exit(1);
    }
    Ok(())
}

async fn run(command: Command, out: &mut Output) -> Result<()> {
    match command {
        Command::Daemon => {
            init_logging();
            daemon::run().await
        }
        Command::Menu { .. } => menu::run().await,
        Command::Completions { shell } => {
            clap_complete::generate(shell, &mut Cli::command(), "btd", &mut std::io::stdout());
            Ok(())
        }
        Command::Man => {
            clap_mangen::Man::new(Cli::command()).render(&mut std::io::stdout())?;
            Ok(())
        }
        Command::List { all } => {
            let list = client().await?.list().await?.map_err(fail)?;
            for d in list.devices.iter().filter(|d| all || d.named || d.paired) {
                out.device(d).await;
            }
            Ok(())
        }
        Command::Scan { seconds, all } => {
            out.say(&format!("scanning for {seconds}s…")).await;
            let mut client = client().await?;
            print_events(client.scan(seconds, all, true).await?, out).await
        }
        Command::Pair { device } => {
            let mut client = client().await?;
            print_events(client.pair(device.as_deref()).await?, out).await
        }
        Command::Remove { device } => {
            let done = client().await?.remove(&device).await?.map_err(fail)?;
            out.say(&format!("removed {}", done.name)).await;
            Ok(())
        }
        Command::Connect { device } => {
            if out.0.is_some() {
                out.say(&format!("connecting {device}…")).await;
            }
            let done = client().await?.connect(&device).await?.map_err(fail)?;
            out.say(&format!("connected {}", done.name)).await;
            Ok(())
        }
        Command::Power { state } => {
            let mut client = client().await?;
            let on = match state {
                None => None,
                Some(PowerState::On) => Some(true),
                Some(PowerState::Off) => Some(false),
                Some(PowerState::Toggle) => Some(!client.power(None).await?.map_err(fail)?.powered),
            };
            let powered = client.power(on).await?.map_err(fail)?.powered;
            let state = if powered { "on" } else { "off" };
            match on {
                None => out.say(state).await,
                Some(_) => out.say(&format!("Bluetooth {state}")).await,
            }
            Ok(())
        }
        Command::Status {
            json,
            follow: false,
        } => {
            let mut client = client().await?;
            print_status(client.status(false).await?, json, false).await
        }
        // A status bar starts it once, so it outlives daemon restarts.
        Command::Status { json, follow: true } => {
            let mut last_error = String::new();
            loop {
                let result = async {
                    let mut client = client().await?;
                    print_status(client.status(true).await?, json, true).await
                }
                .await;
                let error = match result {
                    Ok(()) => "the daemon went away".to_owned(),
                    Err(e) => format!("{e:#}"),
                };
                if error != last_error {
                    eprintln!("btd: {error}; retrying every {}s", FOLLOW_RETRY.as_secs());
                    last_error = error;
                }
                tokio::time::sleep(FOLLOW_RETRY).await;
            }
        }
        Command::Disconnect { device } => {
            let done = client()
                .await?
                .disconnect(device.as_deref())
                .await?
                .map_err(fail)?;
            out.say(&format!("disconnected {}", done.name)).await;
            Ok(())
        }
    }
}

async fn client() -> Result<impl BtdProxy> {
    let path = ipc::socket_path()?;
    unix::connect(&path)
        .await
        .with_context(|| format!("cannot reach btd daemon at {}", path.display()))
}

fn fail(e: BtdError) -> anyhow::Error {
    match e {
        BtdError::Failed { message } => anyhow!(message),
    }
}

fn print_device(d: &Device) {
    let state = if d.connected {
        "connected"
    } else if d.paired {
        "paired"
    } else {
        "seen"
    };
    let kind = if d.audio { "audio" } else { "" };
    // 0: no number that applies here (see the daemon's `Numbers`).
    let number = match d.number {
        0 => "-".to_owned(),
        n => n.to_string(),
    };
    println!(
        "{number:>2}  {}  {:<10} {:<5}  {:>4}  {}",
        d.address,
        state,
        kind,
        battery_column(d),
        d.name
    );
}

/// The battery level for connected devices, e.g. `85%`; empty when unknown.
fn battery_column(d: &Device) -> String {
    match d.battery {
        Some(p) if d.connected => format!("{p}%"),
        _ => String::new(),
    }
}

/// Show a streaming reply: devices as list lines, everything else as text.
async fn print_events(
    events: impl Stream<Item = zlink::Result<Result<Event, BtdError>>>,
    out: &mut Output,
) -> Result<()> {
    pin_mut!(events);
    while let Some(event) = events.next().await {
        let event = event?.map_err(fail)?;
        if let Some(d) = &event.device {
            out.device(d).await;
        }
        if let Some(message) = &event.message {
            out.say(message).await;
        }
    }
    Ok(())
}

/// Print each status as it comes; with `follow` the daemon sends a new one
/// whenever it changes. Always to stdout, also with `--notify`: a status
/// bar reads it. Nothing connected prints nothing, except while following,
/// where an empty line clears what the bar shows.
async fn print_status(
    statuses: impl Stream<Item = zlink::Result<Result<Status, BtdError>>>,
    json: bool,
    follow: bool,
) -> Result<()> {
    pin_mut!(statuses);
    while let Some(status) = statuses.next().await {
        let status = status?.map_err(fail)?;
        let line = match json {
            true => serde_json::to_string(&status)?,
            false => status.line(),
        };
        if follow || !line.is_empty() {
            println!("{line}");
        }
    }
    Ok(())
}

/// Log to the journal when run by systemd, to stderr otherwise.
fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let registry = tracing_subscriber::registry().with(filter);
    if std::env::var_os("JOURNAL_STREAM").is_some()
        && let Ok(journald) = tracing_journald::layer()
    {
        registry.with(journald).init();
    } else {
        registry.with(tracing_subscriber::fmt::layer()).init();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device(connected: bool, battery: Option<u8>) -> Device {
        Device {
            number: 1,
            address: "AA:BB:CC:DD:EE:01".into(),
            name: "RB-M600".into(),
            named: true,
            paired: true,
            trusted: true,
            connected,
            audio_connected: connected,
            audio: true,
            icon: String::new(),
            rssi: None,
            battery,
            path: String::new(),
        }
    }

    #[test]
    fn list_shows_the_battery_of_connected_devices() {
        assert_eq!(battery_column(&device(true, Some(85))), "85%");
        assert_eq!(battery_column(&device(true, Some(100))), "100%");
    }

    #[test]
    fn list_leaves_the_battery_empty_when_unknown() {
        assert_eq!(battery_column(&device(true, None)), "");
        assert_eq!(battery_column(&device(false, Some(85))), "");
    }
}
