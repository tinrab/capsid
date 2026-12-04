

fn main() {
    assert!(!std::path::Path::new("/bin/sh").exists());
    assert!(!std::path::Path::new("/sbin/capsid-agent").exists());
    println!("works");
}
