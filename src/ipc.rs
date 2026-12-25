//! Varlink interface between the daemon and the CLI / rofi menu.

use std::path::PathBuf;

use anyhow::{Result, bail};

use futures_util::Stream;
use serde::{Deserialize, Serialize};
use zlink::{ReplyError, introspect, proxy};

use crate::bluez::Device;

/// The socket lives in `$XDG_RUNTIME_DIR`, which only this user can enter.
/// There is no fallback: in a shared place like `/tmp` other local users
/// could pair or remove devices.
pub fn socket_path() -> Result<PathBuf> {
    match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(dir) if !dir.is_empty() => Ok(PathBuf::from(dir).join("btd.sock")),
        _ => bail!("XDG_RUNTIME_DIR is not set; cannot find the btd socket"),
    }
}

#[derive(Debug, Serialize, Deserialize, introspect::Type)]
pub struct DeviceList {
    pub devices: Vec<Device>,
}

#[derive(Debug, Serialize, Deserialize, introspect::Type)]
pub struct Done {
    pub name: String,
}

#[derive(Debug, Serialize, Deserialize, introspect::Type)]
pub struct Power {
    pub powered: bool,
}

/// One step of a streaming call (`Scan`, `Pair`). A device that was found
/// comes with `device`; progress and the final summary only have `message`.
#[derive(Debug, Serialize, Deserialize, introspect::Type)]
pub struct Event {
    pub message: Option<String>,
    pub device: Option<Device>,
}

/// What `btd status` shows: the adapter's power and the connected devices.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, introspect::Type)]
pub struct Status {
    pub powered: bool,
    /// In `btd list` order.
    pub connected: Vec<Connected>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, introspect::Type)]
pub struct Connected {
    pub name: String,
    pub address: String,
    /// Audio is connected (BlueZ has a media transport for the device), not
    /// just a link.
    pub audio: bool,
}

impl Status {
    /// One line for status bars: `off` when the adapter is off, the
    /// connected devices' names, or nothing when none is connected.
    pub fn line(&self) -> String {
        if !self.powered {
            return "off".into();
        }
        self.connected
            .iter()
            .map(|d| d.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[derive(Debug, PartialEq, ReplyError, introspect::ReplyError)]
#[zlink(interface = "com.theorycorner.Btd")]
pub enum BtdError {
    Failed { message: String },
}

impl From<anyhow::Error> for BtdError {
    fn from(e: anyhow::Error) -> Self {
        BtdError::Failed {
            message: format!("{e:#}"),
        }
    }
}

#[proxy("com.theorycorner.Btd")]
pub trait BtdProxy {
    async fn list(&mut self) -> zlink::Result<Result<DeviceList, BtdError>>;
    async fn connect(&mut self, device: &str) -> zlink::Result<Result<Done, BtdError>>;
    async fn disconnect(&mut self, device: Option<&str>) -> zlink::Result<Result<Done, BtdError>>;
    async fn remove(&mut self, device: &str) -> zlink::Result<Result<Done, BtdError>>;
    async fn power(&mut self, on: Option<bool>) -> zlink::Result<Result<Power, BtdError>>;
    #[zlink(more)]
    async fn scan(
        &mut self,
        seconds: u32,
        all: bool,
        renumber: bool,
    ) -> zlink::Result<impl Stream<Item = zlink::Result<Result<Event, BtdError>>>>;
    #[zlink(more)]
    async fn status(
        &mut self,
        follow: bool,
    ) -> zlink::Result<impl Stream<Item = zlink::Result<Result<Status, BtdError>>>>;
    #[zlink(more)]
    async fn pair(
        &mut self,
        device: Option<&str>,
    ) -> zlink::Result<impl Stream<Item = zlink::Result<Result<Event, BtdError>>>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn connected(name: &str) -> Connected {
        Connected {
            name: name.into(),
            address: "AA:BB:CC:DD:EE:01".into(),
            audio: true,
        }
    }

    #[test]
    fn line_names_the_connected_devices() {
        let status = Status {
            powered: true,
            connected: vec![connected("RB-M600"), connected("MX Master")],
        };
        assert_eq!(status.line(), "RB-M600, MX Master");
    }

    #[test]
    fn line_is_empty_when_nothing_is_connected() {
        let status = Status {
            powered: true,
            connected: vec![],
        };
        assert_eq!(status.line(), "");
    }

    #[test]
    fn line_says_off_when_the_adapter_is_off() {
        let status = Status {
            powered: false,
            connected: vec![],
        };
        assert_eq!(status.line(), "off");
    }

    #[test]
    fn json_has_the_documented_shape() {
        let status = Status {
            powered: true,
            connected: vec![connected("RB-M600")],
        };
        assert_eq!(
            serde_json::to_string(&status).unwrap(),
            r#"{"powered":true,"connected":[{"name":"RB-M600","address":"AA:BB:CC:DD:EE:01","audio":true}]}"#
        );
    }
}
