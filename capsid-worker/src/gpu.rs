use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak, mpsc},
    thread,
    time::{Duration, Instant},
};

use capsid_core::{
    ErrorReport as _,
    diagnostic::{self, Level, Repeated},
    sync::lock,
};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    Instance, PendingReason, Runtime,
    gpu::{Gpu, Kind, State, Vendor},
    time::UnixMillis,
};
use capsid_runtime::{
    Drivers,
    docker::{self, Engine},
    gpu::{self, Assigned, Assignment, Device, Found, Options, Version},
    gvisor::CONTROL_NODES,
};
use capsid_worker_journal::Assigning;

use crate::Worker;

const PROBE_INTERVAL: Duration = Duration::from_secs(10);

// A suite changes what the driver says and waits for the worker to see it.
const PRETENDED_INTERVAL: Duration = Duration::from_millis(250);

// How long the last answer stands while the driver gives no other.
const ANSWER_GRACE: Duration = Duration::from_secs(90);

// A list of fixed drivers this old lacks the holes found since.
const DRIVER_LIST_GRACE: Duration = Duration::from_hours(90 * 24);

const FIRST_ANSWER_TIMEOUT: Duration = Duration::from_secs(25);

const UNKNOWN: &str = "this host's GPUs are unknown";

const SILENT: &str = "the driver does not answer";

#[derive(Default)]
struct Inventory {
    found: Vec<Found>,

    answered: Option<Instant>,
}

// Watches this host's GPUs from a thread of its own, since a failing one can
// hang whoever asks the driver about it.
pub(crate) struct Monitor {
    inventory: Arc<Mutex<Inventory>>,

    pub(crate) headroom_percent: u8,
}

impl Monitor {
    pub(crate) fn start(root: &StateRoot, drivers: &Drivers, options: Options) -> Self {
        let inventory = Arc::new(Mutex::new(Inventory::default()));
        let headroom_percent = options.headroom_percent;
        let probe = Probe {
            root: root.clone(),
            runsc: drivers.gvisor.as_ref().map(|gvisor| gvisor.runsc.clone()),
            engine: drivers.docker.as_ref().map(|docker| docker.engine.clone()),
            options,
        };
        if probe.runsc.is_some() || probe.engine.is_some() {
            let (answered, first) = mpsc::sync_channel(1);
            let watched = Arc::downgrade(&inventory);
            thread::spawn(move || probe.watch(&watched, &answered));
            if first.recv_timeout(FIRST_ANSWER_TIMEOUT).is_err() {
                diagnostic::warning!("this host's GPUs are unknown: {SILENT}");
            }
        }
        Self {
            inventory,
            headroom_percent,
        }
    }

    fn found(&self) -> Vec<Found> {
        let inventory = lock(&self.inventory);
        let stale = inventory
            .answered
            .is_none_or(|answered| answered.elapsed() > ANSWER_GRACE);
        let mut found = inventory.found.clone();
        if stale {
            for device in &mut found {
                device.gpu.used = None;
                device.gpu.state = State::Unknown {
                    reason: SILENT.to_owned(),
                };
            }
        }
        found
    }
}

struct Probe {
    root: StateRoot,

    runsc: Option<PathBuf>,

    engine: Option<Engine>,

    options: Options,
}

impl Probe {
    fn watch(&self, inventory: &Weak<Mutex<Inventory>>, answered: &mpsc::SyncSender<()>) {
        let mut failure = Repeated::at(Level::Warning);
        let mut warned = false;
        loop {
            let (result, interval) = match fault::gpus(&self.root) {
                Some(answer) => (
                    gpu::parse(&answer).map(|devices| self.describe(devices, true)),
                    PRETENDED_INTERVAL,
                ),
                None => (
                    gpu::query().map(|devices| self.describe(devices, false)),
                    PROBE_INTERVAL,
                ),
            };
            let Some(inventory) = inventory.upgrade() else {
                return;
            };
            match result {
                Ok(found) => {
                    failure.update(UNKNOWN, None);
                    let listed = self.options.drivers.updated_at;
                    if !warned
                        && !found.is_empty()
                        && UnixMillis::now().duration_since(listed) > DRIVER_LIST_GRACE
                    {
                        warned = true;
                        diagnostic::warning!(
                            "the list of fixed GPU drivers is older than 90 days, so it lacks later holes; \
                             update capsid or pass --gpu-driver-list"
                        );
                    }

                    let mut inventory = lock(&inventory);
                    inventory.found = with_lost(found, &inventory.found);
                    inventory.answered = Some(Instant::now());
                }
                Err(error) => failure.update(UNKNOWN, Some(error.report().to_string())),
            }

            drop(inventory);
            // Nobody waits for any answer but the first.
            let _ = answered.try_send(());
            thread::sleep(interval);
        }
    }

    fn describe(&self, devices: Vec<Device>, pretended: bool) -> Vec<Found> {
        let Some(driver) = devices.first().map(|device| device.driver.clone()) else {
            return Vec::new();
        };
        let gvisor = self.runsc.as_deref().map(|runsc| {
            if pretended {
                Ok(driver.clone())
            } else {
                self.sandboxed(runsc, &driver)
                    .map_err(|error| error.report().to_string())
            }
        });
        let docker = self.engine.as_ref().map(|engine| {
            if pretended {
                return Ok(BTreeSet::new());
            }

            engine.gpus().map_err(|error| error.report().to_string())
        });
        devices
            .into_iter()
            .map(|device| {
                let mut runtimes = BTreeSet::new();
                let mut refusals = BTreeMap::new();
                let mut offer = |runtime: Runtime, refusal: Option<String>| match refusal {
                    _ if device.split => {
                        refusals.insert(runtime, "it is split with MIG".to_owned());
                    }
                    Some(refusal) => {
                        refusals.insert(runtime, refusal);
                    }
                    None => {
                        runtimes.insert(runtime);
                    }
                };
                let minor = if pretended { None } else { device.minor() };
                if let Some(checked) = &gvisor {
                    let refusal = checked.as_ref().err().cloned().or_else(|| {
                        (!pretended && minor.is_none())
                            .then(|| "its device node is unknown".to_owned())
                    });
                    offer(Runtime::Gvisor, refusal);
                }

                let cdi = docker.as_ref().and_then(|names| {
                    let names = names.as_ref().ok()?;
                    [device.uuid.clone(), device.index.to_string()]
                        .into_iter()
                        .find(|name| names.contains(name))
                        .map(|name| format!("{}={name}", docker::GPU_KIND))
                });
                if let Some(names) = &docker {
                    let refusal = names.as_ref().err().cloned().or_else(|| {
                        (!pretended && cdi.is_none())
                            .then(|| "Docker knows no CDI device for it".to_owned())
                    });
                    offer(Runtime::Docker, refusal);
                }

                Found {
                    gpu: Gpu {
                        uuid: device.uuid.clone(),
                        vendor: Vendor::Nvidia,
                        kind: kind(&device),
                        product: device.product,
                        memory_mib: device.memory_mib,
                        driver: device.driver,
                        state: match device.recovery {
                            Some(action) => State::Unhealthy {
                                reason: format!("the driver asks for: {action}"),
                            },
                            None => State::Ready,
                        },
                        runtimes,
                        holder: None,
                        used: device.used,
                        refusals,
                    },
                    assigned: Assigned {
                        uuid: device.uuid,
                        minor,
                        cdi,
                    },
                    abi: gvisor.as_ref().and_then(|checked| checked.clone().ok()),
                }
            })
            .collect()
    }

    // The version of the driver's interface for sandboxes, or why code that
    // nobody trusts must not reach this driver.
    fn sandboxed(&self, runsc: &Path, driver: &str) -> Result<String> {
        let version: Version = driver.parse()?;
        let accepted = self.options.accepted.as_ref() == Some(&version);
        if !accepted {
            self.options.drivers.check(&version)?;
        }

        if !gpu::clears_memory()? {
            return Err(Error::unsupported(
                "the driver does not clear GPU memory between programs",
            ));
        }

        for node in CONTROL_NODES {
            if !Path::new(node).try_exists()? {
                return Err(Error::unsupported(format!(
                    "{node} is missing; run nvidia-modprobe -u -c 0"
                )));
            }
        }
        Ok(gpu::gvisor_abi(runsc, &version, accepted)?)
    }
}

fn kind(device: &Device) -> Kind {
    Kind::of(&device.product, device.memory_mib)
        .unwrap_or_else(|_| Kind::unnamed(device.memory_mib))
}

// A GPU that the driver stops listing has failed, and may still be assigned.
fn with_lost(mut found: Vec<Found>, before: &[Found]) -> Vec<Found> {
    for lost in before {
        if !found.iter().any(|device| device.gpu.uuid == lost.gpu.uuid) {
            let mut lost = lost.clone();
            lost.gpu.used = None;
            lost.gpu.state = State::Unhealthy {
                reason: "the driver no longer lists it".to_owned(),
            };
            found.push(lost);
        }
    }
    found
}

impl Worker {
    fn found_gpus(&self) -> Result<Vec<Found>> {
        let mut found = self.gpus.found();
        if found.is_empty() {
            return Ok(found);
        }

        let withdrawn: BTreeMap<String, String> =
            capsid_host::read_json_optional(&self.root.withdrawn_gpus())?.unwrap_or_default();
        let holdings = self.journal.list_gpu_holdings()?;
        for device in &mut found {
            let gpu = &mut device.gpu;
            if let Some(reason) = withdrawn.get(&gpu.uuid) {
                gpu.state = State::Withdrawn {
                    reason: reason.clone(),
                };
            }

            gpu.holder = holdings
                .iter()
                .find(|holding| holding.uuid == gpu.uuid)
                .map(|holding| holding.instance);
        }
        Ok(found)
    }

    pub fn gpus(&self) -> Result<Vec<Gpu>> {
        Ok(self
            .found_gpus()?
            .into_iter()
            .map(|found| found.gpu)
            .collect())
    }

    pub(crate) fn assign_gpus(&mut self, instance: &Instance) -> Result<Option<Assignment>> {
        if instance.spec.resources.gpu.is_none() {
            return Ok(None);
        }

        let found = self.found_gpus()?;
        let gpus: Vec<Gpu> = found.iter().map(|found| found.gpu.clone()).collect();
        let uuids = match self
            .journal
            .assign_gpus(instance, &gpus, UnixMillis::now())?
        {
            Assigning::Assigned(uuids) => uuids,
            Assigning::Taken => return Err(Error::from(PendingReason::GpuCapacity)),
            Assigning::Unusable { .. } => return Err(Error::from(PendingReason::GpuUnusable)),
        };
        fault::point(&self.root, "worker_gpus_assigned", instance.attempt)?;
        let devices: Vec<&Found> = found
            .iter()
            .filter(|found| uuids.contains(&found.gpu.uuid))
            .collect();
        let first = devices
            .first()
            .ok_or_else(|| Error::internal("an assigned GPU is no longer listed"))?;
        Ok(Some(Assignment {
            driver: first.gpu.driver.clone(),
            abi: first.abi.clone(),
            devices: devices.iter().map(|found| found.assigned.clone()).collect(),
        }))
    }
}
