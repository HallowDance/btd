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

/// One step of a streaming call (`Scan`, `Pair`). A device that was found
/// comes with `device`; progress and the final summary only have `message`.
#[derive(Debug, Serialize, Deserialize, introspect::Type)]
pub struct Event {
    pub message: Option<String>,
    pub device: Option<Device>,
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
    #[zlink(more)]
    async fn scan(
        &mut self,
        seconds: u32,
        all: bool,
        renumber: bool,
    ) -> zlink::Result<impl Stream<Item = zlink::Result<Result<Event, BtdError>>>>;
    #[zlink(more)]
    async fn pair(
        &mut self,
        device: Option<&str>,
    ) -> zlink::Result<impl Stream<Item = zlink::Result<Result<Event, BtdError>>>>;
}
