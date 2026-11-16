pub const MAX_BYTES: usize = 4096;

pub fn is_absolute(path: &[u8]) -> bool {
    path.starts_with(b"/") && path.len() <= MAX_BYTES && !path.contains(&0)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_an_absolute_path_is_bounded_and_free_of_nul_bytes() {
        assert!(is_absolute(b"/srv/data"));
        assert!(!is_absolute(b"srv/data"));
        assert!(!is_absolute(b"/srv\0data"));
        assert!(is_absolute(&[b'/'; MAX_BYTES]));
        assert!(!is_absolute(&[b'/'; MAX_BYTES + 1]));
    }

    #[test]
    fn test_paths_overlap_only_at_component_boundaries() {
        assert!(overlap("/data", "/data"));
        assert!(overlap("/data", "/data/cache"));
        assert!(overlap("/data/cache", "/data"));
        assert!(!overlap("/data", "/database"));
        assert!(!overlap("/data/a", "/data/b"));
    }
}
