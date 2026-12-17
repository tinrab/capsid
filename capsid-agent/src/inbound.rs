use std::{collections::BTreeSet, fs, io};

use capsid_core::IgnoreNotFound as _;

const TABLES: [&str; 2] = ["/proc/net/tcp", "/proc/net/tcp6"];

// The states of `/proc/net/tcp`, in hexadecimal.
const ESTABLISHED: &str = "01";

const LISTEN: &str = "0A";

// Whether a TCP connection into a listening socket of the guest is open:
// one through a published port, a port forward, or an SSH tunnel. Connections
// to `ignored`, the guest API's own port, don't count, so a program that
// waits on the API can't keep its sandbox awake by waiting.
pub(crate) fn connected(ignored: u16) -> io::Result<bool> {
    let mut text = String::new();
    for table in TABLES {
        if let Some(read) = fs::read_to_string(table).ignore_not_found()? {
            text.push_str(&read);
        }
    }
    Ok(inbound(&text, ignored))
}

fn inbound(text: &str, ignored: u16) -> bool {
    let sockets: Vec<(u16, &str)> = text
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace().skip(1);
            let local = fields.next()?;
            let state = fields.nth(1)?;
            let port = u16::from_str_radix(local.rsplit_once(':')?.1, 16).ok()?;
            Some((port, state))
        })
        .collect();
    let listening: BTreeSet<u16> = sockets
        .iter()
        .filter(|(port, state)| *state == LISTEN && *port != ignored)
        .map(|(port, _)| *port)
        .collect();
    sockets
        .iter()
        .any(|(port, state)| *state == ESTABLISHED && listening.contains(port))
}

#[cfg(test)]
mod tests {
    use std::iter;

    use capsid_protocol::guest::LOOPBACK;

    use super::*;

    const HEADER: &str = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode";

    fn table(rows: &[&str]) -> String {
        iter::once(HEADER)
            .chain(rows.iter().copied())
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn test_only_a_connection_into_a_listening_port_counts() {
        // A server on 8080 and an outgoing connection from port 40000.
        let listening = "   0: 00000000:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1";
        let outgoing = "   1: 02001EAC:9C40 0100A8C0:01BB 01 00000000:00000000 00:00000000 00000000     0        0 2";
        assert!(!inbound(&table(&[listening, outgoing]), LOOPBACK.port()));
        let accepted = "   2: 02001EAC:1F90 0100007F:D431 01 00000000:00000000 00:00000000 00000000     0        0 3";
        assert!(inbound(
            &table(&[listening, outgoing, accepted]),
            LOOPBACK.port()
        ));
        assert!(!inbound(&table(&[listening, accepted]), 8080));
    }
}
