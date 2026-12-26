//! BlueZ access over the system D-Bus.

use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use zbus::{
    Connection, ObjectPath, OwnedObjectPath, OwnedVariant, fdo::ObjectManagerProxy,
    names::OwnedInterfaceName, proxy,
};

/// A2DP sink: the remote device can play our audio.
const UUID_A2DP_SINK: &str = "0000110b-0000-1000-8000-00805f9b34fb";
/// Hands-Free and Headset Profile, the headset's side of each.
const UUID_HFP: &str = "0000111e-0000-1000-8000-00805f9b34fb";
const UUID_HSP: &str = "00001108-0000-1000-8000-00805f9b34fb";
/// Classic HID and HID over GATT (LE): keyboards, mice, game pads.
const UUID_HID: &str = "00001124-0000-1000-8000-00805f9b34fb";
const UUID_HOGP: &str = "00001812-0000-1000-8000-00805f9b34fb";

const MEDIA_TRANSPORT: &str = "org.bluez.MediaTransport1";

#[proxy(interface = "org.bluez.Device1", default_service = "org.bluez")]
pub trait Device1 {
    fn connect(&self) -> zbus::Result<()>;
    fn disconnect(&self) -> zbus::Result<()>;
    fn pair(&self) -> zbus::Result<()>;
    #[zbus(property, name = "UUIDs")]
    fn uuids(&self) -> zbus::Result<Vec<String>>;
    #[zbus(property)]
    fn services_resolved(&self) -> zbus::Result<bool>;
    #[zbus(property)]
    fn set_trusted(&self, trusted: bool) -> zbus::Result<()>;
}

#[proxy(interface = "org.bluez.Adapter1", default_service = "org.bluez")]
pub trait Adapter1 {
    fn start_discovery(&self) -> zbus::Result<()>;
    fn stop_discovery(&self) -> zbus::Result<()>;
    fn remove_device(&self, device: &ObjectPath<'_>) -> zbus::Result<()>;
    #[zbus(property)]
    fn set_powered(&self, powered: bool) -> zbus::Result<()>;
}

#[proxy(
    interface = "org.bluez.AgentManager1",
    default_service = "org.bluez",
    default_path = "/org/bluez"
)]
pub trait AgentManager1 {
    fn register_agent(&self, agent: &ObjectPath<'_>, capability: &str) -> zbus::Result<()>;
    fn request_default_agent(&self, agent: &ObjectPath<'_>) -> zbus::Result<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize, zlink::introspect::Type)]
pub struct Device {
    /// Number shown by `btd list`; filled in by the daemon.
    pub number: u32,
    pub address: String,
    pub name: String,
    /// Whether the device broadcasts a name. Without one BlueZ only knows
    /// its address; `name` is then "(no name)".
    pub named: bool,
    pub paired: bool,
    pub trusted: bool,
    pub connected: bool,
    /// BlueZ has a media transport for the device. `connected` is also true
    /// for a bare LE link, which a dual-mode headset opens while it refuses
    /// audio.
    #[serde(default)]
    pub audio_connected: bool,
    pub audio: bool,
    /// BlueZ icon name, e.g. `audio-headset`, `audio-card`, `input-mouse`.
    pub icon: String,
    /// Signal strength; only present while a scan sees the device.
    pub rssi: Option<i16>,
    /// Charge in percent, from `org.bluez.Battery1`. BlueZ only has it while
    /// the device is connected, and not every device reports one.
    pub battery: Option<u8>,
    pub path: String,
}

type Interfaces = HashMap<OwnedInterfaceName, HashMap<String, OwnedVariant>>;

fn interface<'a>(ifaces: &'a Interfaces, name: &str) -> Option<&'a HashMap<String, OwnedVariant>> {
    ifaces
        .iter()
        .find(|(n, _)| n.as_str() == name)
        .map(|(_, props)| props)
}

fn prop<T: TryFrom<OwnedVariant>>(props: &HashMap<String, OwnedVariant>, key: &str) -> Option<T> {
    props.get(key).and_then(|v| T::try_from(v.clone()).ok())
}

async fn managed_objects(conn: &Connection) -> Result<zbus::fdo::ManagedObjects> {
    let om = ObjectManagerProxy::builder(conn)
        .destination("org.bluez")
        .path("/")
        .build()
        .await?;
    om.get_managed_objects()
        .await
        .context("is bluetoothd running?")
}

/// Every device BlueZ knows about, unnumbered and in no particular order.
pub async fn devices(conn: &Connection) -> Result<Vec<Device>> {
    let objects = managed_objects(conn).await?;
    let with_transport: HashSet<OwnedObjectPath> = objects
        .values()
        .filter_map(|ifaces| interface(ifaces, MEDIA_TRANSPORT))
        .filter_map(|props| prop(props, "Device"))
        .collect();
    let mut out = Vec::new();
    for (path, ifaces) in objects {
        let Some(props) = interface(&ifaces, "org.bluez.Device1") else {
            continue;
        };
        let address: String = prop(props, "Address").unwrap_or_default();
        let uuids: Vec<String> = prop(props, "UUIDs").unwrap_or_default();
        let icon: String = prop(props, "Icon").unwrap_or_default();
        let (named, name) = display_name(
            prop::<String>(props, "Name").is_some(),
            prop(props, "Alias"),
            &address,
        );
        out.push(Device {
            number: 0,
            name,
            named,
            address,
            paired: prop(props, "Paired").unwrap_or(false),
            trusted: prop(props, "Trusted").unwrap_or(false),
            connected: prop(props, "Connected").unwrap_or(false),
            audio_connected: with_transport.contains(&path),
            audio: uuids.iter().any(|u| u == UUID_A2DP_SINK) || icon.starts_with("audio-"),
            icon,
            rssi: prop(props, "RSSI"),
            battery: interface(&ifaces, "org.bluez.Battery1").and_then(|p| prop(p, "Percentage")),
            path: path.to_string(),
        });
    }
    Ok(out)
}

/// Whether `uuid` is an input profile: whoever offers it can type into the
/// session once trusted.
pub fn is_hid(uuid: &str) -> bool {
    uuid.eq_ignore_ascii_case(UUID_HID) || uuid.eq_ignore_ascii_case(UUID_HOGP)
}

/// Check that a device picked as a headset offers what a headset offers. The
/// icon it was picked by comes from a class the device claims itself, so a
/// keyboard can pose as a headset; trusted, it could then type into the
/// session.
pub fn headset_ok(uuids: &[String]) -> Result<()> {
    if uuids.iter().any(|u| is_hid(u)) {
        bail!("it also offers keyboard/mouse input (HID), which a headset doesn't");
    }
    let audio = [UUID_A2DP_SINK, UUID_HFP, UUID_HSP];
    if !uuids
        .iter()
        .any(|u| audio.iter().any(|a| u.eq_ignore_ascii_case(a)))
    {
        bail!("it offers no headset audio profile (A2DP, HFP or HSP)");
    }
    Ok(())
}

/// Names come over the air from any device in range. Replace control
/// characters with spaces, drop bidi overrides and isolates, and trim, so the
/// name is safe in rofi rows, terminals, status lines and notifications.
pub(crate) fn clean_name(raw: &str) -> String {
    raw.chars()
        .filter(|c| !matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}'))
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .trim()
        .to_string()
}

/// Whether a device has a real name, and the name to show. BlueZ fills Alias
/// with the dashed address when there is no Name.
fn display_name(has_name: bool, alias: Option<String>, address: &str) -> (bool, String) {
    let alias = alias.map(|a| clean_name(&a));
    let has_name = has_name && alias.as_ref().is_none_or(|a| !a.is_empty());
    let named = has_name
        || alias
            .as_ref()
            .is_some_and(|a| !a.is_empty() && *a != address.replace(':', "-"));
    let name = match alias {
        Some(a) if named => a,
        _ => "(no name)".into(),
    };
    (named, name)
}

/// The first Bluetooth adapter.
pub async fn adapter(conn: &Connection) -> Result<Adapter1Proxy<'_>> {
    let path = managed_objects(conn)
        .await?
        .into_iter()
        .find(|(_, ifaces)| ifaces.keys().any(|i| i.as_str() == "org.bluez.Adapter1"))
        .map(|(path, _)| path)
        .context("no Bluetooth adapter found")?;
    Ok(Adapter1Proxy::builder(conn).path(path).build().await?)
}

/// Whether the first Bluetooth adapter is powered on; false without one.
pub async fn powered(conn: &Connection) -> Result<bool> {
    Ok(managed_objects(conn)
        .await?
        .values()
        .find_map(|ifaces| interface(ifaces, "org.bluez.Adapter1"))
        .and_then(|props| prop(props, "Powered"))
        .unwrap_or(false))
}

/// Whether BlueZ refused a call because the adapter is off.
pub fn is_not_ready(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<zbus::Error>(),
            Some(zbus::Error::MethodError(name, ..)) if name.as_str() == "org.bluez.Error.NotReady"
        )
    })
}

/// Find a device by exact address or case-insensitive name substring.
/// Numbers are looked up by the daemon, which knows what they refer to.
pub fn find(devices: &[Device], query: &str) -> Result<Device> {
    if let Some(d) = devices
        .iter()
        .find(|d| d.address.eq_ignore_ascii_case(query))
    {
        return Ok(d.clone());
    }
    let q = query.to_lowercase();
    let hits: Vec<_> = devices
        .iter()
        .filter(|d| d.name.to_lowercase().contains(&q))
        .collect();
    match hits.len() {
        1 => Ok(hits[0].clone()),
        0 => bail!("no device matches '{query}'"),
        _ => bail!(
            "'{query}' matches several devices: {}",
            hits.iter()
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// The single connected device; fails if none or several are connected.
pub fn only_connected(devices: &[Device]) -> Result<Device> {
    let connected: Vec<_> = devices.iter().filter(|d| d.connected).collect();
    match connected.len() {
        1 => Ok(connected[0].clone()),
        0 => bail!("no device is connected"),
        _ => bail!(
            "several devices are connected, name one: {}",
            connected
                .iter()
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

pub async fn device_proxy<'a>(conn: &'a Connection, path: &str) -> Result<Device1Proxy<'a>> {
    let path = OwnedObjectPath::try_from(path.to_owned())?;
    Ok(Device1Proxy::builder(conn).path(path).build().await?)
}

pub async fn connect(conn: &Connection, path: &str) -> Result<()> {
    device_proxy(conn, path).await?.connect().await?;
    Ok(())
}

pub async fn disconnect(conn: &Connection, path: &str) -> Result<()> {
    device_proxy(conn, path).await?.disconnect().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uuids(list: &[&str]) -> Vec<String> {
        list.iter().map(|u| u.to_string()).collect()
    }

    #[test]
    fn audio_only_headset_passes() {
        assert!(headset_ok(&uuids(&[UUID_A2DP_SINK, UUID_HFP])).is_ok());
        assert!(headset_ok(&uuids(&[UUID_HSP])).is_ok());
        assert!(headset_ok(&uuids(&[&UUID_A2DP_SINK.to_uppercase()])).is_ok());
    }

    #[test]
    fn headset_with_hid_fails() {
        assert!(headset_ok(&uuids(&[UUID_A2DP_SINK, UUID_HFP, UUID_HID])).is_err());
        assert!(headset_ok(&uuids(&[UUID_A2DP_SINK, UUID_HOGP])).is_err());
    }

    #[test]
    fn hid_only_fails() {
        assert!(headset_ok(&uuids(&[UUID_HID])).is_err());
        assert!(headset_ok(&uuids(&[UUID_HOGP])).is_err());
    }

    #[test]
    fn no_audio_profile_fails() {
        assert!(headset_ok(&[]).is_err());
        // Audio source (a phone) and AVRCP only.
        let e = headset_ok(&uuids(&[
            "0000110a-0000-1000-8000-00805f9b34fb",
            "0000110e-0000-1000-8000-00805f9b34fb",
        ]));
        assert!(e.is_err());
    }

    fn dev(number: u32, address: &str, name: &str, connected: bool) -> Device {
        Device {
            number,
            address: address.into(),
            name: name.into(),
            named: true,
            paired: true,
            trusted: true,
            connected,
            audio_connected: false,
            audio: false,
            icon: String::new(),
            rssi: None,
            battery: None,
            path: String::new(),
        }
    }

    fn list() -> Vec<Device> {
        vec![
            dev(1, "AA:BB:CC:DD:EE:01", "WH-1000XM4", false),
            dev(2, "AA:BB:CC:DD:EE:02", "Sony Speaker", true),
            dev(3, "AA:BB:CC:DD:EE:03", "MX Master", false),
        ]
    }

    #[test]
    fn find_by_address_ignores_case() {
        assert_eq!(find(&list(), "aa:bb:cc:dd:ee:03").unwrap().number, 3);
    }

    #[test]
    fn find_by_name_substring_ignores_case() {
        assert_eq!(find(&list(), "master").unwrap().number, 3);
        assert_eq!(find(&list(), "SONY").unwrap().number, 2);
    }

    #[test]
    fn find_reports_no_match_and_ambiguity() {
        let err = find(&list(), "airpods").unwrap_err().to_string();
        assert!(err.contains("no device matches 'airpods'"), "{err}");
        let err = find(&list(), "m").unwrap_err().to_string();
        assert!(err.contains("several devices"), "{err}");
        assert!(
            err.contains("WH-1000XM4") && err.contains("MX Master"),
            "{err}"
        );
        assert!(!err.contains("Sony"), "{err}");
    }

    #[test]
    fn only_connected_needs_exactly_one() {
        assert_eq!(only_connected(&list()).unwrap().number, 2);

        let mut none = list();
        none[1].connected = false;
        let err = only_connected(&none).unwrap_err().to_string();
        assert!(err.contains("no device is connected"), "{err}");

        let mut two = list();
        two[0].connected = true;
        let err = only_connected(&two).unwrap_err().to_string();
        assert!(err.contains("several devices are connected"), "{err}");
    }

    fn method_error(name: &str) -> anyhow::Error {
        let call = zbus::Message::method_call("/org/bluez/hci0/dev_AA", "Connect")
            .build(&())
            .unwrap();
        let name = zbus::names::OwnedErrorName::try_from(name.to_owned()).unwrap();
        anyhow::Error::from(zbus::Error::MethodError(name, None, call)).context("connecting failed")
    }

    #[test]
    fn not_ready_means_the_adapter_is_off() {
        assert!(is_not_ready(&method_error("org.bluez.Error.NotReady")));
        assert!(!is_not_ready(&method_error("org.bluez.Error.Failed")));
        assert!(!is_not_ready(&anyhow::anyhow!("org.bluez.Error.NotReady")));
    }

    const ADDR: &str = "AA:BB:CC:DD:EE:01";

    #[test]
    fn alias_equal_to_dashed_address_is_no_name() {
        let (named, name) = display_name(false, Some("AA-BB-CC-DD-EE-01".into()), ADDR);
        assert!(!named);
        assert_eq!(name, "(no name)");
    }

    #[test]
    fn alias_is_the_name_when_it_differs_from_the_address() {
        let (named, name) = display_name(false, Some("My Headset".into()), ADDR);
        assert!(named);
        assert_eq!(name, "My Headset");
    }

    #[test]
    fn a_name_property_makes_the_device_named() {
        // The device may really be called its address; Name says it is a name.
        let (named, name) = display_name(true, Some("AA-BB-CC-DD-EE-01".into()), ADDR);
        assert!(named);
        assert_eq!(name, "AA-BB-CC-DD-EE-01");
    }

    #[test]
    fn no_alias_is_no_name() {
        assert_eq!(display_name(false, None, ADDR), (false, "(no name)".into()));
        // Name without Alias shouldn't happen; there is still nothing to show.
        assert_eq!(display_name(true, None, ADDR), (true, "(no name)".into()));
    }

    #[test]
    fn hostile_names_are_cleaned() {
        for raw in [
            "x\n← Back\0icon\x1fgo-previous",
            "a\rb",
            "\x1b[31mred",
            "c1\u{9b}31m",
            "evil\u{202E}gnp.exe",
            "\u{2066}iso\u{2069}",
        ] {
            let (named, name) = display_name(true, Some(raw.into()), ADDR);
            assert!(named);
            assert!(
                !name.chars().any(|c| c.is_control()
                    || matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')),
                "{raw:?} -> {name:?}"
            );
        }
        assert_eq!(display_name(true, Some("a\nb".into()), ADDR).1, "a b");
    }

    #[test]
    fn a_name_with_nothing_left_is_no_name() {
        let (named, name) = display_name(true, Some("\n\x1b\u{202E} ".into()), ADDR);
        assert!(!named);
        assert_eq!(name, "(no name)");
    }
}
