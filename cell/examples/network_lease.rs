//! Kernel-level lease fixture. The Python driver owns every namespace and path.

use std::{
    fs,
    io::{self, Read, Write},
    path::Path,
};

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["network-dns", "--state-dir", root, "--attempt", attempt] => {
            cell::egress::run_dns(Path::new(root), attempt.parse().map_err(io::Error::other)?)
        }
        ["hold", root, attempt] => {
            let attempt = attempt.parse().map_err(io::Error::other)?;
            let directory = Path::new(root).join("attempts").join(format!("{attempt}"));
            fs::create_dir_all(&directory)?;
            let mut lease = cell::egress::NetworkLease::start(
                &directory,
                attempt,
                rustix::process::geteuid().as_raw(),
                cell::egress::NetworkPlan {
                    options: Default::default(),
                    public: true,
                    private: None,
                    restricted: None,
                    proxy_socket: None,
                },
            )?;
            println!("READY");
            io::stdout().flush()?;
            if io::stdin().read(&mut [0])? != 0 {
                return Err(io::Error::other("close stdin to release the network"));
            }
            lease.close()
        }
        ["cleanup", root, attempt] => cell::egress::cleanup(
            Path::new(root).join("attempts").join(attempt).as_path(),
            attempt.parse().map_err(io::Error::other)?,
        ),
        _ => Err(io::Error::other(
            "use hold ROOT ATTEMPT or cleanup ROOT ATTEMPT",
        )),
    }
}
