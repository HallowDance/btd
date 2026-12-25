//! The kernel's rfkill switch for Bluetooth. A soft block keeps BlueZ from
//! powering the adapter on; btd lifts it through `/dev/rfkill`, which
//! systemd's uaccess rule usually lets the logged-in user write.

use std::{fs, io::Write, path::Path};

const SYSFS: &str = "/sys/class/rfkill";
const DEVICE: &str = "/dev/rfkill";

/// `RFKILL_TYPE_BLUETOOTH` and `RFKILL_OP_CHANGE_ALL` from `linux/rfkill.h`.
const TYPE_BLUETOOTH: u8 = 2;
const OP_CHANGE_ALL: u8 = 3;

#[derive(Debug, Default, PartialEq)]
pub struct Block {
    /// Blocked in software (`rfkill block`, a desktop's airplane mode).
    pub soft: bool,
    /// Blocked by a hardware switch or key; only that switch undoes it.
    pub hard: bool,
}

/// How the Bluetooth rfkill switches are set; not blocked if there are none.
pub fn bluetooth() -> Block {
    bluetooth_in(Path::new(SYSFS))
}

fn bluetooth_in(dir: &Path) -> Block {
    let mut block = Block::default();
    let Ok(entries) = fs::read_dir(dir) else {
        return block;
    };
    let read = |path: &Path, name: &str| fs::read_to_string(path.join(name)).unwrap_or_default();
    for entry in entries.flatten() {
        let path = entry.path();
        if read(&path, "type").trim() != "bluetooth" {
            continue;
        }
        block.soft |= read(&path, "soft").trim() == "1";
        block.hard |= read(&path, "hard").trim() == "1";
    }
    block
}

/// Lift the soft block of every Bluetooth switch, like
/// `rfkill unblock bluetooth`. Fails without write access to `/dev/rfkill`.
pub fn unblock() -> std::io::Result<()> {
    fs::OpenOptions::new()
        .write(true)
        .open(DEVICE)?
        .write_all(&unblock_event())
}

/// A `struct rfkill_event` in its original 8-byte form, which every kernel
/// accepts: index (unused with CHANGE_ALL), type, op, soft, hard.
fn unblock_event() -> [u8; 8] {
    let mut event = [0; 8];
    event[4] = TYPE_BLUETOOTH;
    event[5] = OP_CHANGE_ALL;
    event
}

#[cfg(test)]
mod tests {
    use super::*;

    fn switch(dir: &Path, name: &str, kind: &str, soft: u8, hard: u8) {
        let path = dir.join(name);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("type"), format!("{kind}\n")).unwrap();
        fs::write(path.join("soft"), format!("{soft}\n")).unwrap();
        fs::write(path.join("hard"), format!("{hard}\n")).unwrap();
    }

    fn sysfs(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("btd-rfkill-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn only_bluetooth_switches_count() {
        let dir = sysfs("wlan");
        switch(&dir, "rfkill0", "bluetooth", 0, 0);
        switch(&dir, "rfkill1", "wlan", 1, 1);
        assert_eq!(bluetooth_in(&dir), Block::default());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn soft_and_hard_blocks_are_told_apart() {
        let dir = sysfs("blocked");
        switch(&dir, "rfkill0", "bluetooth", 1, 0);
        assert_eq!(
            bluetooth_in(&dir),
            Block {
                soft: true,
                hard: false
            }
        );
        switch(&dir, "rfkill2", "bluetooth", 0, 1);
        assert_eq!(
            bluetooth_in(&dir),
            Block {
                soft: true,
                hard: true
            }
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn no_switches_is_not_blocked() {
        assert_eq!(
            bluetooth_in(Path::new("/nonexistent/rfkill")),
            Block::default()
        );
    }

    #[test]
    fn unblock_event_unblocks_all_bluetooth() {
        assert_eq!(unblock_event(), [0, 0, 0, 0, 2, 3, 0, 0]);
    }
}
