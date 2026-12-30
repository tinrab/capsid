use std::{io::Write as _, num::NonZeroU16, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, Name, RequestId, Selector,
    access::Whoami,
    api::{SecretMetadata, route},
    checkpoint::{
        Checkpoint, CreateRequest as CheckpointRequest, ShareRequest as CheckpointShare,
        State as CheckpointState,
    },
    dataset::{Inspection as DatasetInspection, Pinned},
    dev::BOX,
    private_network::NetworkTarget,
    workload::{FailoverPolicy, Inspection as WorkloadInspection, RemoveRequest, Spec},
};
use capsid_protocol::ContentDigest;
use clap::Args;
use serde::Serialize;

use crate::{
    checkpoint::{self, Until},
    dev::{
        Found, build,
        instance::{
            Boxed, Start, Target, awake_replica, box_spec, deploy, ensure_project,
            network::{find_network, like_network},
            no_project, share_sources, target,
        },
        preview, tags,
    },
    image::steps::StepOptions,
    output::Output,
    tree,
    workload::follow,
};

// The workload `capsid dev prebuild` runs, and the start of its checkpoints'
// names, `prebuild-KEY-SNAPSHOT`.
const PREBUILD: &str = "prebuild";

const PREBUILD_KEY_DIGITS: usize = 16;

// What the progress of `capsid dev fork` starts with.
const FORK: &str = "fork";

#[derive(Args)]
pub(crate) struct PrebuildArgs {
    #[arg(long, help = "Remove the environment's prebuilds instead")]
    rm: bool,
}

#[derive(Args)]
pub(crate) struct ForkArgs {
    #[arg(help = "The copies' names, projects below the instance; fork-1 to fork-N by default")]
    names: Vec<Name>,

    #[arg(long, conflicts_with = "names", help = "How many copies to make")]
    count: Option<NonZeroU16>,

    #[arg(long, help = "The instance to copy; dev-PERSON by default")]
    from: Option<String>,

    #[arg(
        long,
        help = "Keep the checkpoints the copies started from, for later copies"
    )]
    keep: bool,
}

// What a new box starts from: a checkpoint of the same box, and the snapshot of
// the current project that it holds.
pub(crate) struct Seed {
    pub(crate) checkpoint: Checkpoint,

    pub(crate) version: u32,

    pub(crate) sources: Pinned,
}

// The newest ready prebuild of `boxed` in the current project.
pub(crate) async fn seed(
    client: &Client,
    target: &Target,
    boxed: &Boxed<'_>,
) -> Result<Option<Seed>> {
    let key = key(boxed, &target.parent)?;
    let newest = prebuilds(client, &key)
        .await?
        .into_iter()
        .filter(|(record, _)| record.shared && matches!(record.state, CheckpointState::Ready))
        .max_by_key(|(_, version)| *version);
    let Some((checkpoint, version)) = newest else {
        return Ok(None);
    };
    let path = route::dataset(&boxed.found.sources()?);
    let held: DatasetInspection = client.get(&path).await?;
    Ok(Some(Seed {
        checkpoint,
        version,
        sources: Pinned {
            dataset: held.dataset.id,
            project: held.dataset.project,
            content: None,
        },
    }))
}

// The key of a box's prebuilds in the project at `project`: a digest of its
// launch, with the prebuild commands, whatever snapshot it starts from.
fn key(boxed: &Boxed<'_>, project: &str) -> Result<String> {
    let launch = boxed.launch(Start {
        project,
        version: 0,
        pinned: None,
    })?;
    let digest = ContentDigest::of(&serde_json::to_vec(&launch)?);
    Ok(digest.hex().chars().take(PREBUILD_KEY_DIGITS).collect())
}

// The prebuilds of the current project with `key`, each with the snapshot it
// started from.
async fn prebuilds(client: &Client, key: &str) -> Result<Vec<(Checkpoint, u32)>> {
    let prefix = format!("{PREBUILD}-{key}-");
    let records: Vec<Checkpoint> = client.list(route::CHECKPOINTS).await?;
    Ok(records
        .into_iter()
        .filter(|record| {
            !matches!(
                record.state,
                CheckpointState::Deleting | CheckpointState::Deleted
            )
        })
        .filter_map(|record| {
            let version = record
                .name
                .as_deref()?
                .strip_prefix(&prefix)?
                .parse()
                .ok()?;
            Some((record, version))
        })
        .collect())
}

#[derive(Serialize)]
struct Removed {
    removed: Vec<String>,
}

#[derive(Serialize)]
struct Prebuilt {
    checkpoint: String,

    snapshot: u32,
}

// Starts a box of the environment in the current project, without services,
// waits for its first start and the prebuild commands, and saves it for the
// boxes of instances below to start from; then removes the box.
pub(crate) async fn prebuild(
    client: &Client,
    found: &Found,
    args: PrebuildArgs,
    output: Output,
) -> Result<ExitCode> {
    let lock = found.lock()?;
    let runtime = found.runtime(client, false).await?;
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let project = whoami.project.ok_or_else(no_project)?;
    let image = build::build(
        client,
        found,
        &lock,
        runtime,
        StepOptions::default(),
        output,
    )
    .await?;
    let boxed = Boxed {
        found,
        lock: &lock,
        image,
        runtime,
        gpu: None,
    };
    let key = key(&boxed, &project)?;
    if !args.rm {
        check_secrets(client, found).await?;
    }

    let older = prebuilds(client, &key).await?;
    if args.rm {
        for (record, _) in &older {
            discard(client, record).await?;
        }

        let removed = Removed {
            removed: older
                .into_iter()
                .filter_map(|(record, _)| record.name)
                .collect(),
        };
        output.show(&removed, |out| {
            writeln!(out, "{} prebuilds removed", removed.removed.len())
        })?;
        return Ok(ExitCode::SUCCESS);
    }

    let version = tree::take(client, &found.tree()?, output).await?;
    let name = format!("{PREBUILD}-{key}-{}", version.number);
    if older
        .iter()
        .any(|(record, _)| record.name.as_deref() == Some(name.as_str()))
    {
        let prebuilt = Prebuilt {
            checkpoint: name,
            snapshot: version.number,
        };
        output.line(
            &prebuilt,
            format_args!("{} is up to date", prebuilt.checkpoint),
        )?;
        return Ok(ExitCode::SUCCESS);
    }

    share_sources(client, found).await?;
    let launch = boxed.launch(Start {
        project: &project,
        version: version.number,
        pinned: None,
    })?;
    let spec = box_spec(PREBUILD, found, launch)?;
    deploy(client, PREBUILD, spec, output).await?;
    let selector: Selector = PREBUILD.parse()?;
    let inspection: WorkloadInspection = client.get(&route::workload(&selector)).await?;
    let instance = inspection
        .replicas
        .iter()
        .find_map(|replica| replica.instance.as_ref())
        .ok_or_else(|| Error::internal("the prebuild box is not running"))?;
    output.progress(format_args!("{PREBUILD}: checkpointing the box"));
    capture_shared(client, instance, Some(name.clone())).await?;

    let removal = RemoveRequest {
        request_id: RequestId::new(),
        volumes: true,
    };
    let inspection: WorkloadInspection = client
        .post(&route::workload_remove(&selector), &removal)
        .await?;
    follow::removal(client, inspection, follow::SETTLE_TIMEOUT).await?;
    for (record, _) in &older {
        discard(client, record).await?;
    }

    let prebuilt = Prebuilt {
        checkpoint: name,
        snapshot: version.number,
    };
    output.line(&prebuilt, &prebuilt.checkpoint)?;
    Ok(ExitCode::SUCCESS)
}

// A prebuild's memory holds the environment's secrets, and the instances below
// start from it.
async fn check_secrets(client: &Client, found: &Found) -> Result<()> {
    let secrets = &found.file.environment.secrets;
    if secrets.is_empty() {
        return Ok(());
    }

    let own: Vec<SecretMetadata> = client.list(route::SECRETS).await?;
    let private: Vec<String> = own
        .into_iter()
        .filter(|secret| !secret.shared)
        .map(|secret| secret.name)
        .filter(|name| {
            secrets
                .values()
                .any(|binding| binding.secret.as_str() == name)
        })
        .collect();
    if private.is_empty() {
        return Ok(());
    }
    Err(Error::precondition_failed(format!(
        "a prebuild holds the secrets of [environment], and the projects below can't read {}; \
         share each with `capsid secret share NAME --with subtree`",
        private.join(", ")
    )))
}

#[derive(Serialize)]
struct Forked {
    instance: String,

    copies: Vec<String>,
}

// Copies a running instance into projects below it. Each workload's replica
// is checkpointed without stopping and shared with the projects below; each
// copy gets a network like the instance's, at the same addresses, and the
// workloads seeded from the checkpoints. Services first, then the box, one
// after the other, so a service's data is as of its own checkpoint.
pub(crate) async fn fork(
    client: &Client,
    found: &Found,
    args: ForkArgs,
    output: Output,
) -> Result<ExitCode> {
    let source = target(client, args.from).await?;
    let names: Vec<Name> = match args.count {
        Some(count) => (1..=count.get())
            .map(|number| Ok(format!("fork-{number}").parse()?))
            .collect::<Result<_>>()?,
        None if args.names.is_empty() => vec!["fork-1".parse()?],
        None => args.names,
    };

    let seeds = capture_all(&source, found, output).await?;
    let network = find_network(&source.client).await?;
    let mut copies = Vec::new();
    for name in names {
        let path = format!("{}/{name}", source.path);
        let copy = Target {
            client: client.clone().in_project(Some(path.clone())),
            name,
            parent: source.parent.clone(),
            path,
        };
        ensure_project(client, found, &copy).await?;
        let network = match &network {
            Some(network) => Some(like_network(&copy.client, network).await?),
            None => None,
        };
        let tagged = tags(found, Some(copy.name.as_str()))?;
        for (inspection, record) in &seeds {
            let mut template = inspection.revision.spec.clone();
            template.seed = Some(record.id.to_string());
            template.launch.tags = tagged.clone();
            if let (Some(attachment), Some(network)) =
                (&mut template.launch.private_network, &network)
            {
                attachment.network = NetworkTarget::Id(network.id);
            }

            let spec = Spec {
                failover: FailoverPolicy::default(),
                autoscale: None,
                disruption: Default::default(),
                replicas: inspection.workload.desired_replicas,
                template,
            };
            deploy(&copy.client, FORK, spec, output).await?;
        }

        preview::put(&copy.client, FORK, &found.file.dev.forward, output).await?;
        copies.push(copy.path);
    }

    // A seed starts only a replica's first attempt, so the copies no longer
    // need the checkpoints.
    if !args.keep {
        for (_, record) in &seeds {
            discard(&source.client, record).await?;
        }
    }

    let forked = Forked {
        instance: source.path,
        copies,
    };
    output.show(&forked, |out| {
        forked
            .copies
            .iter()
            .try_for_each(|copy| writeln!(out, "{copy}"))
    })?;
    Ok(ExitCode::SUCCESS)
}

// Checkpoints the replica of each service and then the box.
async fn capture_all(
    source: &Target,
    found: &Found,
    output: Output,
) -> Result<Vec<(WorkloadInspection, Checkpoint)>> {
    let workloads = found
        .file
        .services
        .keys()
        .map(ToString::to_string)
        .chain([BOX.to_owned()]);
    let mut seeds = Vec::new();
    for name in workloads {
        let selector: Selector = name.parse()?;
        let inspection: WorkloadInspection = source.client.get(&route::workload(&selector)).await?;
        let instance = awake_replica(&source.client, &selector)
            .await?
            .ok_or_else(|| {
                Error::precondition_failed(format!(
                    "{name} of {} is not running; run `capsid dev up`",
                    source.path
                ))
            })?;
        output.progress(format_args!("{FORK}: checkpointing {name}"));
        let record = capture_shared(&source.client, &instance, None).await?;
        seeds.push((inspection, record));
    }

    Ok(seeds)
}

// Checkpoints `instance` without stopping it, and shares the checkpoint with
// the projects below.
async fn capture_shared(
    client: &Client,
    instance: &Instance,
    name: Option<String>,
) -> Result<Checkpoint> {
    let request = CheckpointRequest {
        request_id: RequestId::new(),
        instance: instance.id.to_string(),
        name,
        keep_running: true,
        page_cache: None,
    };
    let record =
        checkpoint::capture(client, &request, Until::Ready, checkpoint::CREATE_TIMEOUT).await?;
    Ok(client
        .post(
            &route::checkpoint_share(record.id),
            &CheckpointShare { shared: true },
        )
        .await?)
}

async fn discard(client: &Client, record: &Checkpoint) -> Result<()> {
    let wait = Some(checkpoint::REMOVE_TIMEOUT);
    checkpoint::discard(client, record.id, RequestId::new(), wait).await?;
    Ok(())
}
