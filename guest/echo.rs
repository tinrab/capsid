

fn main() {
    assert!(!std::path::Path::new("/bin/sh").exists());
    assert!(!std::path::Path::new("/sbin/cell-agent").exists());
    println!("works");
}
