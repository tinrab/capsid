use capsid_core::units::{KIB, bytes_usize};

pub const MAX_BYTES: usize = bytes_usize(4 * KIB);

pub(crate) const MAX_COMPONENT_BYTES: usize = 255;

// What the kernel and the guest agent keep in every guest.
const RESERVED: [&str; 4] = ["/dev", "/proc", "/sys", "/run/capsid"];

pub fn is_absolute(path: &[u8]) -> bool {
    path.starts_with(b"/") && path.len() <= MAX_BYTES && !path.contains(&0)
}

// One name within a directory: never empty, `.`, or `..`, and free of `/` and
// NUL bytes.
pub fn is_component(name: &[u8]) -> bool {
    !name.is_empty()
        && name.len() <= MAX_COMPONENT_BYTES
        && !name.contains(&0)
        && !name.contains(&b'/')
        && !matches!(name, b"." | b"..")
}

// A guest path the host may mount or publish onto: absolute, below the root,
// made of normal components without control characters, and outside every
// reserved tree.
pub fn is_guest_target(target: &str) -> bool {
    let Some(relative) = target.strip_prefix('/') else {
        return false;
    };
    is_absolute(target.as_bytes())
        && !relative.is_empty()
        && relative
            .split('/')
            .all(|component| is_component(component.as_bytes()))
        && !target.chars().any(char::is_control)
        && !RESERVED.iter().any(|reserved| overlap(reserved, target))
}

pub fn overlap(left: &str, right: &str) -> bool {
    left == right
        || left
            .strip_prefix(right)
            .is_some_and(|suffix| suffix.starts_with('/'))
        || right
            .strip_prefix(left)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

// Whether `target` is `parent` or lies below it.
pub fn within(parent: &str, target: &str) -> bool {
    target
        .strip_prefix(parent)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}
