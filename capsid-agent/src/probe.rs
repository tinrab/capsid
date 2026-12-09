use std::{
    fs,
    io::Write,
    net::{Ipv4Addr, TcpListener},
    path::Path,
    time::Duration,
};

use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{boot::Platform, ports::PROBE};

const MARKER: &str = "/.capsid-probe";
const GPU_CONTROL: &str = "/dev/nvidiactl";
const DEADLINE: Duration = Duration::from_secs(20);

pub(crate) fn run(gpu: bool) -> Result<()> {
    if gpu && !Path::new(GPU_CONTROL).exists() {
        return Err(Error::not_found(
            "the container has no NVIDIA control device",
        ));
    }

    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let transport = Transport::for_platform(Platform::Container);
    let listener = transport.listen(PROBE)?;
    let kept = Path::new(MARKER).exists();
    if !kept {
        fs::File::create(MARKER)?.sync_all()?;
    }

    let mut host = transport.connect(PROBE)?;
    host.write_all(if kept { b"kept\n" } else { b"fresh\n" })?;
    let mut stream = listener
        .accept_within(DEADLINE)?
        .ok_or_else(|| Error::timed_out("container probe timed out"))?;
    stream.write_all(b"ok\n")?;
    Ok(())
}
