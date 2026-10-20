//! Static application fixture with no shell or Cell files in its image.

fn main() {
    assert!(!std::path::Path::new("/bin/sh").exists());
    assert!(!std::path::Path::new("/sbin/cell-agent").exists());
    println!("works");
}
