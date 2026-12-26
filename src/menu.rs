//! rofi script mode: `rofi -show btd -modi "btd:btd menu" -show-icons`.
//!
//! rofi runs `btd menu` for the entries and runs it again with the chosen
//! entry's `info` in `$ROFI_INFO`. Printing entries keeps rofi open; printing
//! nothing closes it. Slow actions run in a detached `btd --notify ...` so
//! rofi closes at once and the result shows up as a notification.

use std::{
    os::unix::process::CommandExt,
    process::{Command, Stdio},
};

use anyhow::{Context, Result};
use futures_util::{StreamExt, pin_mut};

use crate::{bluez::Device, client, fail, ipc::BtdProxy};

const SCAN_SECONDS: u32 = 8;

pub async fn run() -> Result<()> {
    let info = std::env::var("ROFI_INFO").unwrap_or_default();
    let (action, address) = parse_info(&info);
    match action {
        "toggle" => {
            let devices = client().await?.list().await?.map_err(fail)?.devices;
            let connected = devices.iter().any(|d| d.address == address && d.connected);
            background(&[if connected { "disconnect" } else { "connect" }, address])
        }
        "pair-new" => background(&["pair"]),
        "power-on" => background(&["power", "on"]),
        "power-off" => background(&["power", "off"]),
        "pair" => background(&["pair", address]),
        "scan" => scan_menu().await,
        "remove-menu" => remove_menu().await,
        "remove" => {
            let done = client().await?.remove(address).await?.map_err(fail)?;
            main_menu(Some(&format!("Removed {}", done.name))).await
        }
        _ => main_menu(None).await,
    }
}

/// Split a row's `info` into action and address, e.g. `toggle:AA:BB:...`.
/// The address keeps its colons; entries without one get an empty address.
fn parse_info(info: &str) -> (&str, &str) {
    info.split_once(':').unwrap_or((info, ""))
}

async fn main_menu(message: Option<&str>) -> Result<()> {
    let mut client = client().await?;
    if !client.power(None).await?.map_err(fail)?.powered {
        header("bluetooth", Some(message.unwrap_or("Bluetooth is off")));
        row("Turn Bluetooth on", "bluetooth-active", "power-on");
        return Ok(());
    }
    let devices = client.list().await?.map_err(fail)?.devices;
    header("bluetooth", message);
    for d in devices.iter().filter(|d| d.paired) {
        let (mark, state) = if d.connected {
            ("●", connected_state(d.battery))
        } else {
            ("○", String::new())
        };
        row(
            &format!("{mark} {}{state}", d.name),
            icon(d),
            &format!("toggle:{}", d.address),
        );
    }
    row("Pair new headset", "list-add", "pair-new");
    row(
        &format!("Scan and pair… ({SCAN_SECONDS} s)"),
        "system-search",
        "scan",
    );
    row("Remove…", "list-remove", "remove-menu");
    row("Turn Bluetooth off", "bluetooth-disabled", "power-off");
    Ok(())
}

/// What follows a connected device's name in the menu.
fn connected_state(battery: Option<u8>) -> String {
    match battery {
        Some(p) => format!("  connected · {p}%"),
        None => "  connected".to_owned(),
    }
}

async fn scan_menu() -> Result<()> {
    let mut client = client().await?;
    // Pairs by address, so it leaves the numbers of a `btd scan` alone.
    let events = client.scan(SCAN_SECONDS, false, false).await?;
    pin_mut!(events);
    let mut found: Vec<Device> = Vec::new();
    while let Some(event) = events.next().await {
        if let Some(d) = event?.map_err(fail)?.device
            && !d.paired
        {
            found.push(d);
        }
    }
    let message = if found.is_empty() {
        "Nothing new found. Is the device in pairing mode?"
    } else {
        "Pick a device to pair"
    };
    header("pair", Some(message));
    for d in &found {
        row(
            &format!("{}  {}", d.name, d.address),
            icon(d),
            &format!("pair:{}", d.address),
        );
    }
    row("← Back", "go-previous", "back");
    Ok(())
}

async fn remove_menu() -> Result<()> {
    let devices = client().await?.list().await?.map_err(fail)?.devices;
    header("remove", Some("Unpair and forget a device"));
    for d in devices.iter().filter(|d| d.paired) {
        row(&d.name, icon(d), &format!("remove:{}", d.address));
    }
    row("← Back", "go-previous", "back");
    Ok(())
}

fn header(prompt: &str, message: Option<&str>) {
    println!("\0prompt\x1f{prompt}");
    println!("\0no-custom\x1ftrue");
    if let Some(m) = message {
        println!("\0message\x1f{m}");
    }
}

fn row(text: &str, icon: &str, info: &str) {
    println!("{}", row_line(text, icon, info));
}

fn row_line(text: &str, icon: &str, info: &str) -> String {
    format!("{text}\0icon\x1f{icon}\x1finfo\x1f{info}")
}

fn icon(d: &Device) -> &str {
    if d.icon.is_empty() {
        "bluetooth"
    } else {
        &d.icon
    }
}

/// Run `btd --notify <args>` detached, so rofi can close right away.
fn background(args: &[&str]) -> Result<()> {
    Command::new(std::env::current_exe()?)
        .arg("--notify")
        .args(args.iter().filter(|a| !a.is_empty()))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .context("cannot start btd in the background")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{connected_state, parse_info, row_line};

    #[test]
    fn a_hostile_name_makes_one_row_with_one_option_block() {
        let name = crate::bluez::clean_name("x\n← Back\0icon\x1fgo-previous\x1finfo\x1fremove:AA");
        let line = row_line(&name, "bluetooth", "pair:BB");
        assert!(!line.contains('\n'));
        assert_eq!(line.matches('\0').count(), 1);
        assert_eq!(line.matches('\x1f').count(), 3);
    }

    #[test]
    fn connected_row_shows_the_battery() {
        assert_eq!(connected_state(Some(85)), "  connected · 85%");
        assert_eq!(connected_state(None), "  connected");
    }

    #[test]
    fn info_keeps_the_address_colons() {
        assert_eq!(
            parse_info("toggle:AA:BB:CC:DD:EE:01"),
            ("toggle", "AA:BB:CC:DD:EE:01")
        );
        assert_eq!(
            parse_info("remove:AA:BB:CC:DD:EE:01").1,
            "AA:BB:CC:DD:EE:01"
        );
    }

    #[test]
    fn info_without_an_address() {
        assert_eq!(parse_info("scan"), ("scan", ""));
        assert_eq!(parse_info("pair-new"), ("pair-new", ""));
    }

    #[test]
    fn empty_info_is_the_main_menu() {
        // rofi's first run has no ROFI_INFO.
        assert_eq!(parse_info(""), ("", ""));
    }
}
