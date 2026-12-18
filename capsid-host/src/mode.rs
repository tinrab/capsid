use std::fs;

use capsid_model::RuntimeMode;
use rustix::process;

use crate::error::Result;

const UID_MAP: &str = "/proc/self/uid_map";

// The whole ID range mapped to itself: the host's own user namespace.
const INITIAL_MAP: [&str; 3] = ["0", "0", "4294967295"];

// The jailer needs root in the host's own user namespace; a daemon that is
// root only in a namespace of its own, or isn't root, confines its VMs.
pub fn runtime_mode() -> Result<RuntimeMode> {
    Ok(mode(
        process::geteuid().is_root(),
        &fs::read_to_string(UID_MAP)?,
    ))
}

// The effective user ID as the parent user namespace sees it, so a process in
// an attempt's namespace of its own names the same user as its worker.
pub fn outer_uid() -> Result<u32> {
    let uid = process::geteuid().as_raw();
    Ok(outer(uid, &fs::read_to_string(UID_MAP)?).unwrap_or(uid))
}

fn outer(uid: u32, uid_map: &str) -> Option<u32> {
    uid_map.lines().find_map(|line| {
        let mut fields = line.split_whitespace().map(str::parse::<u32>);
        let (Some(Ok(inside)), Some(Ok(outside)), Some(Ok(count))) =
            (fields.next(), fields.next(), fields.next())
        else {
            return None;
        };
        let offset = uid.checked_sub(inside)?;
        (offset < count)
            .then(|| outside.checked_add(offset))
            .flatten()
    })
}

fn mode(root: bool, uid_map: &str) -> RuntimeMode {
    let initial = uid_map.split_whitespace().eq(INITIAL_MAP);
    if root && initial {
        RuntimeMode::Jailed
    } else {
        RuntimeMode::Confined
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_root_in_the_hosts_own_user_namespace_is_jailed() {
        let initial = "         0          0 4294967295\n";
        assert_eq!(mode(true, initial), RuntimeMode::Jailed);
        assert_eq!(mode(false, initial), RuntimeMode::Confined);
        let mapped_root = "         0       1000          1\n";
        assert_eq!(mode(true, mapped_root), RuntimeMode::Confined);
    }

    #[test]
    fn test_the_outer_uid_maps_through_the_namespace() {
        assert_eq!(
            outer(1000, "         0          0 4294967295\n"),
            Some(1000)
        );
        assert_eq!(outer(0, "         0       1000          1\n"), Some(1000));
        assert_eq!(outer(5, "         0       1000          1\n"), None);
    }
}
