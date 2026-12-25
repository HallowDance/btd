//! D-Bus signals that make a reconnect worth trying right away instead of
//! waiting out the backoff, and that may change what `btd status` shows.

use std::{collections::HashMap, time::Instant};

use anyhow::Result;
use futures_util::{StreamExt, stream::select_all};
use tokio::sync::{mpsc, watch as watch_channel};
use zbus::{
    Connection, MatchRule, Message, MessageStream, OwnedObjectPath, OwnedVariant, message::Type,
    names::OwnedInterfaceName,
};

pub enum Wake {
    /// The adapter powered on, bluetoothd (re)started or the system resumed:
    /// whatever made the device unreachable may be gone.
    System(&'static str),
    /// A device showed signs of life: its link came up, or a scan saw it.
    Device {
        path: String,
        why: &'static str,
        at: Instant,
    },
}

/// Forward wake-up events to `tx` until the bus connection goes away, and
/// mark `changed` on every signal: any of them may change the status.
pub async fn watch(
    bus: Connection,
    tx: mpsc::Sender<Wake>,
    changed: watch_channel::Sender<()>,
) -> Result<()> {
    let rules = [
        (
            "org.bluez",
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
        ),
        (
            "org.bluez",
            "org.freedesktop.DBus.ObjectManager",
            "InterfacesAdded",
        ),
        // Only for the status: an audio transport or a device went away.
        (
            "org.bluez",
            "org.freedesktop.DBus.ObjectManager",
            "InterfacesRemoved",
        ),
        (
            "org.freedesktop.login1",
            "org.freedesktop.login1.Manager",
            "PrepareForSleep",
        ),
    ];
    let mut streams = Vec::new();
    for (sender, interface, member) in rules {
        let rule = MatchRule::builder()
            .msg_type(Type::Signal)
            .sender(sender)
            .interface(interface)
            .member(member)
            .build()?;
        streams.push(MessageStream::for_match_rule(rule, &bus, None).await?);
    }
    let mut messages = select_all(streams);
    while let Some(msg) = messages.next().await {
        changed.send_replace(());
        if let Some(wake) = msg.ok().and_then(|m| classify(&m))
            && tx.send(wake).await.is_err()
        {
            break;
        }
    }
    Ok(())
}

fn classify(msg: &Message) -> Option<Wake> {
    let header = msg.header();
    let path = header.path()?.to_string();
    match header.member()?.as_str() {
        "PropertiesChanged" => {
            let (interface, changed, _): (String, HashMap<String, OwnedVariant>, Vec<String>) =
                msg.body().deserialize().ok()?;
            let is_true = |key: &str| {
                changed
                    .get(key)
                    .and_then(|v| bool::try_from(v.clone()).ok())
                    .unwrap_or(false)
            };
            match interface.as_str() {
                "org.bluez.Adapter1" if is_true("Powered") => {
                    Some(Wake::System("Bluetooth adapter powered on"))
                }
                "org.bluez.Device1" => {
                    let why = if is_true("Connected") {
                        "link came up"
                    } else if changed.contains_key("RSSI") {
                        "seen nearby"
                    } else {
                        return None;
                    };
                    Some(Wake::Device {
                        path,
                        why,
                        at: Instant::now(),
                    })
                }
                _ => None,
            }
        }
        "InterfacesAdded" => {
            let (_, interfaces): (
                OwnedObjectPath,
                HashMap<OwnedInterfaceName, HashMap<String, OwnedVariant>>,
            ) = msg.body().deserialize().ok()?;
            interfaces
                .keys()
                .any(|i| i.as_str() == "org.bluez.Adapter1")
                .then_some(Wake::System("Bluetooth adapter appeared"))
        }
        // The argument is true before suspending and false after resuming.
        "PrepareForSleep" => {
            let sleeping: bool = msg.body().deserialize().ok()?;
            (!sleeping).then_some(Wake::System("resumed from suspend"))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zbus::Variant;

    const DEV: &str = "/org/bluez/hci0/dev_B8_20_8E_B8_F4_54";

    fn changed(path: &str, interface: &str, key: &str, value: Variant<'_>) -> Message {
        let props = HashMap::from([(key, value)]);
        Message::signal(path, "org.freedesktop.DBus.Properties", "PropertiesChanged")
            .build(&(interface, props, Vec::<String>::new()))
            .unwrap()
    }

    fn sleep(sleeping: bool) -> Message {
        Message::signal(
            "/org/freedesktop/login1",
            "org.freedesktop.login1.Manager",
            "PrepareForSleep",
        )
        .build(&sleeping)
        .unwrap()
    }

    #[test]
    fn device_link_up_wakes() {
        let msg = changed(DEV, "org.bluez.Device1", "Connected", Variant::from(true));
        assert!(matches!(classify(&msg), Some(Wake::Device { path, .. }) if path == DEV));
    }

    #[test]
    fn device_seen_by_scan_wakes() {
        let msg = changed(DEV, "org.bluez.Device1", "RSSI", Variant::from(-60i16));
        assert!(matches!(classify(&msg), Some(Wake::Device { .. })));
    }

    #[test]
    fn device_link_down_does_not_wake() {
        let msg = changed(DEV, "org.bluez.Device1", "Connected", Variant::from(false));
        assert!(classify(&msg).is_none());
    }

    #[test]
    fn transport_changes_do_not_wake() {
        let msg = changed(
            &format!("{DEV}/fd0"),
            "org.bluez.MediaTransport1",
            "Volume",
            Variant::from(64u16),
        );
        assert!(classify(&msg).is_none());
    }

    #[test]
    fn adapter_power_on_wakes() {
        let on = changed(
            "/org/bluez/hci0",
            "org.bluez.Adapter1",
            "Powered",
            Variant::from(true),
        );
        assert!(matches!(classify(&on), Some(Wake::System(_))));
        let off = changed(
            "/org/bluez/hci0",
            "org.bluez.Adapter1",
            "Powered",
            Variant::from(false),
        );
        assert!(classify(&off).is_none());
    }

    #[test]
    fn resume_wakes_but_suspend_does_not() {
        assert!(matches!(classify(&sleep(false)), Some(Wake::System(_))));
        assert!(classify(&sleep(true)).is_none());
    }
}
