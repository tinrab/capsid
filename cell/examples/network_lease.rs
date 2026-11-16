use std::{
    ffi::OsString,
    fs,
    io::{self, Read, Write},
    path::Path,
};

use cell::host::{
    StateLayout,
    internal::{self, Invocation, Task},
};

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        [subcommand, helper @ ..] if *subcommand == internal::SUBCOMMAND => {
            let invocation =
                Invocation::parse(helper.iter().map(OsString::from)).map_err(io::Error::other)?;
            match invocation.task {
                Task::NetworkDns { attempt } => {
                    cell::egress::run_dns(&invocation.state_dir, attempt)
                }
                _ => Err(io::Error::other("unknown helper")),
            }
        }
        ["hold", root, attempt] => {
            let attempt = attempt.parse().map_err(io::Error::other)?;
            let directory = Path::new(root).attempt(attempt);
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
        ["cleanup", root, attempt] => {
            let attempt = attempt.parse().map_err(io::Error::other)?;
            cell::egress::cleanup(&Path::new(root).attempt(attempt), attempt)
        }
        _ => Err(io::Error::other(
            "use hold ROOT ATTEMPT or cleanup ROOT ATTEMPT",
        )),
    }
}
