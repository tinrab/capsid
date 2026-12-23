use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs,
    io::{self, BufRead as _, Write as _},
    net::IpAddr,
    path::PathBuf,
    process::Command,
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread,
    time::Duration,
};

use capsid_core::{
    ErrorReport as _, diagnostic,
    files::{atomic_write, private_directory},
};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    SharedAddressId,
    edge::addresses::{AddressReport, AddressState, AddressStatus, Floating, PeerAddress, Sharing},
};
use capsid_protocol::reason;

use crate::{
    bird::{self, ESTABLISHED},
    daemon::Daemon,
    host::{self, Applied, Network, Way},
    keepalived::{self, Held},
    plan::{Announcement, Plan},
    rules::{self, Passing, Rules, Target},
};

const BIRD: &str = "bird";

const BIRD_CONFIG: &str = "bird.conf";

const BIRD_SOCKET: &str = "bird.ctl";

const KEEPALIVED: &str = "keepalived";

const KEEPALIVED_CONFIG: &str = "keepalived.conf";

const CHANGES: &str = "changes.json";

// A daemon that says nothing for this long hangs, and so does its edge.
const SILENCE_TIMEOUT: Duration = Duration::from_secs(5);

// Serves the daemon that started it: each line of standard input is a `Plan`,
// and a line of standard output says what became of it. When the input ends,
// so does all that the helper did to the host.
pub fn run(state: &StateRoot) -> Result<()> {
    let mut upkeep = Upkeep::create(state.edge_address())?;
    let plans = plans();
    let served = upkeep.serve(&plans);
    upkeep.stop()?;
    served
}

fn plans() -> Receiver<serde_json::Result<Plan>> {
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let Ok(line) = line else {
                return;
            };
            if sender.send(serde_json::from_str(&line)).is_err() {
                return;
            }
        }
    });
    receiver
}

// What the host knows of a BGP peer.
enum Found {
    Peer { address: IpAddr, way: Way },

    NoGateway,

    NoRoute { address: IpAddr },
}

// The shared addresses of this host, with all that they need on it.
struct Upkeep {
    directory: PathBuf,

    applied: Applied,

    bird: Daemon,

    bird_config: String,

    keepalived: Daemon,

    keepalived_config: String,

    held: Held,

    rules: Option<Rules>,
}

impl Upkeep {
    fn create(directory: PathBuf) -> Result<Self> {
        private_directory(&directory)?;
        // keepalived reads paths from its configuration, in quotes.
        let directory = fs::canonicalize(directory)?;
        if directory.to_string_lossy().contains(['"', '\n']) {
            return Err(Error::invalid(
                "shared addresses need a state directory without quotes in its path",
            ));
        }

        let applied = Applied::recover(directory.join(CHANGES))?;
        Rules::new(0).apply(&BTreeMap::new())?;
        Ok(Self {
            held: Held::create(&directory)?,
            directory,
            applied,
            bird: Daemon::new(BIRD),
            bird_config: String::new(),
            keepalived: Daemon::new(KEEPALIVED),
            keepalived_config: String::new(),
            rules: None,
        })
    }

    fn serve(&mut self, plans: &Receiver<serde_json::Result<Plan>>) -> Result<()> {
        let mut last = None;
        loop {
            match plans.recv_timeout(SILENCE_TIMEOUT) {
                Ok(plan) => {
                    let plan = plan?;
                    let report = self.reach(&plan)?;
                    let mut line = serde_json::to_vec(&report)?;
                    line.push(b'\n');
                    // The daemon is gone, which the input will say too.
                    if io::stdout().write_all(&line).is_err() {
                        return Ok(());
                    }

                    last = Some(plan);
                }
                Err(RecvTimeoutError::Timeout) => {
                    if let Some(plan) = &mut last {
                        for announcement in plan.addresses.values_mut() {
                            announcement.serving = false;
                        }

                        self.reach(plan)?;
                    }
                }
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }

    // Brings the host to what `plan` says, from wherever it is. An address that
    // can't be set up as it should be isn't announced at all.
    fn reach(&mut self, plan: &Plan) -> Result<AddressReport> {
        let error = match self.follow(plan) {
            Ok(report) => return Ok(report),
            Err(error) => error,
        };
        diagnostic::error!("shared addresses: {}", error.report());
        self.stop_daemons()?;
        Ok(plan
            .addresses
            .keys()
            .map(|id| {
                let status = AddressStatus::new(AddressState::Failed, Some(reason::of(&error)));
                (*id, status)
            })
            .collect())
    }

    fn follow(&mut self, plan: &Plan) -> Result<AddressReport> {
        if plan.addresses.is_empty() {
            // A plan that failed on its way has changes but no rules yet.
            if self.rules.is_some() || !self.applied.is_empty() {
                self.stop()?;
            }
            return Ok(AddressReport::new());
        }

        let network = Network::read()?;
        let mut report = AddressReport::new();
        let shared: BTreeSet<IpAddr> = plan
            .addresses
            .values()
            .map(|announcement| announcement.spec.address)
            .collect();
        let mut usable = Vec::new();
        for (id, announcement) in &plan.addresses {
            let address = announcement.spec.address;
            match network.holder(address) {
                Some(interface) if !self.applied.floats(address) => {
                    let reason = format!("{interface} of this host has the address already");
                    report.insert(*id, AddressStatus::new(AddressState::Failed, Some(reason)));
                }
                _ => usable.push((*id, announcement)),
            }
        }

        let mut rules = Rules::new(plan.port);
        for (id, announcement) in &usable {
            let address = announcement.spec.address;
            self.applied.assign(&network, address)?;
            let mut status = AddressStatus::new(AddressState::Withdrawn, None);
            status.links = network.links(address, &shared);
            rules.add(address, self.pass(&network, announcement, &mut status)?);
            report.insert(*id, status);
        }

        let passed = rules::passed(shared.iter().copied())?;
        if self.rules.as_ref() != Some(&rules) {
            rules.apply(&passed)?;
            self.rules = Some(rules);
        }

        for (id, announcement) in &usable {
            if let Some(status) = report.get_mut(id) {
                status.passes_to = announcement.passes_to;
                status.passed_packets = passed
                    .get(&announcement.spec.address)
                    .copied()
                    .unwrap_or_default();
            }
        }

        self.announce(plan.identity, &usable, &mut report)?;
        self.float(&network, &usable, &mut report)?;
        self.applied.release(
            &usable
                .iter()
                .map(|(_, announcement)| announcement.spec.address)
                .collect(),
        )?;
        Ok(report)
    }

    // Finds the other edges that share a link with this one.
    fn pass(
        &mut self,
        network: &Network,
        announcement: &Announcement,
        status: &mut AddressStatus,
    ) -> Result<Passing> {
        let mut passing = Passing::default();
        for (node, addresses) in &announcement.others {
            for address in addresses {
                let Some(way) = host::way_to(*address).filter(|way| way.direct) else {
                    continue;
                };
                let Some(link_address) = network.link_address(*address, &way) else {
                    continue;
                };
                passing.neighbors.insert(link_address);
                status.neighbors.insert(*node);
                self.prepare_link(&way)?;
                if announcement.passes_to == Some(*node) && passing.target.is_none() {
                    passing.target = Some(Target {
                        address: *address,
                        device: way.device,
                    });
                }
            }
        }
        Ok(passing)
    }

    fn prepare_link(&mut self, way: &Way) -> Result<()> {
        if way.local.is_ipv4() {
            self.applied.keep_quiet(&way.device)?;
            self.applied.accept_detours(&way.device)?;
        }
        Ok(())
    }

    fn announce(
        &mut self,
        identity: u32,
        usable: &[(SharedAddressId, &Announcement)],
        report: &mut AddressReport,
    ) -> Result<()> {
        let mut config = bird::Config::new(identity);
        let mut sessions: BTreeMap<SharedAddressId, BTreeSet<IpAddr>> = BTreeMap::new();
        let mut problems: BTreeMap<SharedAddressId, String> = BTreeMap::new();
        for (id, announcement) in usable {
            let Sharing::Bgp(bgp) = &announcement.spec.sharing else {
                continue;
            };
            let prefix = bgp.prefix(announcement.spec.address);
            if announcement.serving {
                config.serve(prefix);
            }

            let found = sessions.entry(*id).or_default();
            for peer in &bgp.peers {
                let (address, way) = match self.find_peer(peer.address)? {
                    Found::Peer { address, way } => (address, way),
                    Found::NoGateway => {
                        problems.insert(*id, "the host has no default gateway".to_owned());
                        continue;
                    }
                    Found::NoRoute { address } => {
                        let problem = format!("the host has no route to the BGP peer {address}");
                        problems.insert(*id, problem);
                        continue;
                    }
                };
                let password = announcement.password.as_ref();
                if config.announce(address, way.local, bgp, peer, password, prefix) {
                    found.insert(address);
                } else {
                    problems.insert(
                        *id,
                        format!("another record has other settings for the BGP peer {address}"),
                    );
                }
            }
        }

        let shown = self.run_bird(&config)?;
        for (id, announcement) in usable {
            let (Some(peers), Some(status)) = (sessions.get(id), report.get_mut(id)) else {
                continue;
            };
            status.sessions = bird::sessions(peers.iter().copied(), &shown);
            let up = status
                .sessions
                .iter()
                .any(|session| session.state == ESTABLISHED);
            if !announcement.serving {
                continue;
            }

            status.reason = self.bird.failure().or_else(|| problems.remove(id));
            status.state = if up {
                AddressState::Announced
            } else {
                status
                    .reason
                    .get_or_insert_with(|| "no BGP session is up".to_owned());
                AddressState::Failed
            };
        }
        Ok(())
    }

    // The peer's address with the way to it.
    fn find_peer(&mut self, peer: PeerAddress) -> Result<Found> {
        let address = match peer {
            PeerAddress::Ip(address) => address,
            PeerAddress::Gateway => match host::default_gateway()? {
                Some(gateway) => gateway,
                None => return Ok(Found::NoGateway),
            },
        };
        let Some(way) = host::way_to(address) else {
            return Ok(Found::NoRoute { address });
        };
        if way.local.is_ipv4() {
            self.applied.keep_quiet(&way.device)?;
        }
        Ok(Found::Peer { address, way })
    }

    // Has BIRD follow `config`, and answers what it says of its protocols.
    fn run_bird(&mut self, config: &bird::Config) -> Result<String> {
        if config.is_empty() {
            self.bird_config.clear();
            self.bird.stop()?;
            return Ok(String::new());
        }

        let config = config.to_string();
        let changed = config != self.bird_config;
        if changed {
            self.bird_config.clear();
            self.write(BIRD_CONFIG, &config)?;
        }

        let args = ["-f", "-c", BIRD_CONFIG, "-s", BIRD_SOCKET];
        let started = !self.bird.runs();
        if !self.bird.keep(&self.directory, &args)? {
            return Ok(String::new());
        }

        // BIRD opens its socket shortly after its start, so it is asked again
        // the next time.
        if !changed || started || self.configure_bird()? {
            self.bird_config = config;
        }
        Ok(self.ask_bird(&["show", "protocols"])?.unwrap_or_default())
    }

    // Whether BIRD took the configuration in its file; `false` if it can't be
    // asked yet.
    fn configure_bird(&self) -> Result<bool> {
        let Some(answer) = self.ask_bird(&["configure"])? else {
            return Ok(false);
        };
        if !bird::reconfigured(&answer) {
            return Err(Error::internal(format!(
                "BIRD refused its configuration: {}",
                answer.lines().last().unwrap_or_default()
            )));
        }
        Ok(true)
    }

    // `None` if BIRD doesn't listen, which `birdc` says only on standard error.
    fn ask_bird(&self, command: &[&str]) -> Result<Option<String>> {
        let output = Command::new("birdc")
            .current_dir(&self.directory)
            .args(["-s", BIRD_SOCKET])
            .args(command)
            .output()?;
        Ok((!output.stdout.is_empty())
            .then(|| String::from_utf8_lossy(&output.stdout).into_owned()))
    }

    fn float(
        &mut self,
        network: &Network,
        usable: &[(SharedAddressId, &Announcement)],
        report: &mut AddressReport,
    ) -> Result<()> {
        let mut config = keepalived::Config::new(&self.directory);
        let mut groups = Vec::new();
        for (id, announcement) in usable {
            let Sharing::Floating(floating) = &announcement.spec.sharing else {
                continue;
            };
            let address = announcement.spec.address;
            let Some(interface) = network.neighborhood(address) else {
                if let Some(status) = report.get_mut(id) {
                    status.state = AddressState::Failed;
                    status.reason = Some(format!("no network of this host has {address}"));
                }

                continue;
            };
            self.applied.may_float(address, interface)?;
            if address.is_ipv4() {
                self.applied.keep_quiet(interface)?;
            }

            config.join(address, interface, floating);
            self.track(floating, announcement.serving)?;
            groups.push((*id, floating.router_id, announcement));
        }

        let runs = self.run_keepalived(&config)?;
        for (id, router_id, announcement) in groups {
            let address = announcement.spec.address;
            let Some(status) = report.get_mut(&id) else {
                continue;
            };
            let held = self.held.contains(router_id);
            match network.holder(address) {
                // Renewing it could bring back what keepalived just took off.
                Some(_) if held && !announcement.serving => {}
                Some(interface) if held => host::renew(address, interface)?,
                _ => self.applied.drop_floating(network, address)?,
            }

            status.state = if held {
                AddressState::Announced
            } else if !announcement.serving {
                continue;
            } else if runs {
                AddressState::Standby
            } else {
                AddressState::Failed
            };
            status.reason = self.keepalived.failure();
        }
        Ok(())
    }

    fn track(&self, floating: &Floating, serving: bool) -> Result<()> {
        let path = keepalived::track_file(&self.directory, floating.router_id);
        let value = if serving { "0\n" } else { "1\n" };
        if fs::read_to_string(&path).is_ok_and(|held| held == value) {
            return Ok(());
        }
        // keepalived watches the file itself, so it is written in place.
        Ok(fs::write(path, value)?)
    }

    fn run_keepalived(&mut self, config: &keepalived::Config) -> Result<bool> {
        if config.is_empty() {
            self.keepalived_config.clear();
            self.keepalived.stop()?;
            self.held.clear()?;
            return Ok(false);
        }

        let config = config.to_string();
        let changed = config != self.keepalived_config;
        if changed {
            self.keepalived_config.clear();
            self.write(KEEPALIVED_CONFIG, &config)?;
        }

        let args = [
            OsString::from("--dont-fork"),
            "--vrrp".into(),
            "--use-file".into(),
            self.directory.join(KEEPALIVED_CONFIG).into(),
            "--pid".into(),
            self.directory.join("keepalived.pid").into(),
            "--vrrp_pid".into(),
            self.directory.join("vrrp.pid").into(),
        ];
        let started = !self.keepalived.runs();
        if started {
            self.held.clear()?;
        }

        let runs = self.keepalived.keep(&self.directory, &args)?;
        if !runs {
            self.held.clear()?;
        } else if changed && !started {
            self.keepalived.reload()?;
        }

        self.held.update()?;
        self.keepalived_config = config;
        Ok(runs)
    }

    fn write(&self, name: &str, config: &str) -> Result<()> {
        atomic_write(&self.directory.join(name), |file| {
            file.write_all(config.as_bytes())
        })?;
        Ok(())
    }

    fn stop_daemons(&mut self) -> Result<()> {
        self.bird.stop()?;
        self.keepalived.stop()
    }

    fn stop(&mut self) -> Result<()> {
        self.stop_daemons()?;
        Rules::new(0).apply(&BTreeMap::new())?;
        self.applied.undo()?;
        self.rules = None;
        Ok(())
    }
}
