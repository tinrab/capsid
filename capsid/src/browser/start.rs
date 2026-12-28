use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use capsid_client::Client;
use capsid_core::{millis, units::KIB};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, Launch, Name, PullPolicy, Resources, RunSpec, Runtime, Validate as _,
    VolumeMountRequest,
    api::{RunRequest, route},
    bundle::Mount,
    edge,
    image::CatalogEntry,
    volume::{Filesystem, Spec as VolumeSpec},
};
use capsid_protocol::{Probe, secrets::SecretBinding};
use capsid_screen::{MAX_HEIGHT, MAX_WIDTH};
use clap::Args;
use tokio::fs;

use crate::{
    browser::build::NAME,
    cli::{RequestArgs, parse},
    egress,
    image::steps::ready,
    instance::create::{self, CheckpointArgs},
    output::Output,
    private_network::AttachmentArgs,
    runtime, volume,
};

// The driver's socket, which is there once it holds a connection to Chromium.
const READY_FILE: &str = "/run/browser/driver.sock";

const PROFILE_DIRECTORY: &str = "/home/browser/profile";

const PROFILE_MIB: u64 = 4 * KIB;

// About what a browser with one page uses.
const RESERVE_MIB: u32 = 1024;

// The user that Chromium runs as.
const BROWSER_UID: u32 = 1000;

const EXTENSION_MANIFEST: &str = "manifest.json";

// Where the start script looks for unpacked extensions.
const EXTENSIONS_DIRECTORY: &str = "/opt/browser/extensions";

// Tells the program that types secrets which host each is for.
const HOSTS_VARIABLE: &str = "BROWSER_SECRETS";

// What the start script reads.
const WINDOW_SIZE_VARIABLE: &str = "BROWSER_WINDOW_SIZE";

const LANGUAGE_VARIABLE: &str = "BROWSER_LANGUAGE";

const TIME_ZONE_VARIABLE: &str = "TZ";

const RECORD_VARIABLE: &str = "BROWSER_RECORD";

const MIN_WINDOW_SIDE: u16 = 200;

const MAX_LANGUAGE_BYTES: usize = 35;

const START_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Args)]
pub(crate) struct StartArgs {
    #[arg(help = "A name for the browser's sandbox")]
    name: Name,

    #[arg(help = "The page to open")]
    url: Option<String>,

    #[arg(long, default_value = NAME, help = "The browser's image, from `capsid browser build`")]
    image: String,

    #[arg(
        long,
        value_name = "VOLUME",
        help = "Keep cookies, logins, and history in this volume, which one browser at a time mounts; Capsid creates it if it's missing"
    )]
    profile: Option<Name>,

    #[arg(
        long = "secret",
        value_name = "NAME=SECRET@HOST",
        value_parser = secret,
        help = "A secret of the project that `capsid browser fill` types as NAME, only into pages of HOST; repeat for several"
    )]
    pub(crate) secrets: Vec<(String, Secret)>,

    #[arg(long, help = "Where the browser may connect; `public` by default")]
    pub(crate) egress: Option<EgressPolicy>,

    #[arg(
        long,
        conflicts_with = "egress",
        help = "The egress policy of the browser, by name or ID:REVISION"
    )]
    pub(crate) egress_policy: Option<String>,

    #[command(flatten)]
    network: AttachmentArgs,

    #[arg(
        long,
        value_name = "WIDTHxHEIGHT",
        value_parser = window_size,
        help = "The size of the screen, which the window fills; 1280x800 by default"
    )]
    window_size: Option<String>,

    #[arg(
        long = "extension",
        value_name = "DIRECTORY",
        help = "Load the unpacked Chromium extension in a directory here; repeat for several"
    )]
    extensions: Vec<PathBuf>,

    #[arg(
        long,
        value_name = "ZONE",
        help = "The time zone of the browser, such as Europe/Berlin; UTC by default"
    )]
    timezone: Option<String>,

    #[arg(
        long,
        value_parser = language,
        help = "The language of the browser and what it asks sites for, such as de-DE; en-US by default"
    )]
    language: Option<String>,

    #[arg(
        long,
        help = "Record the screen into /var/lib/recordings, which `capsid cp` copies out"
    )]
    pub(crate) record: bool,

    #[arg(
        long,
        help = "The runtime; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[arg(
        long,
        value_parser = parse::duration,
        default_value = "10m",
        help = "Sleep after this long with nobody connected and no code running"
    )]
    sleep_after: Duration,

    #[command(flatten)]
    checkpoint: CheckpointArgs,

    #[arg(long, default_value_t = 2, help = "The browser's virtual CPUs")]
    cpus: u8,

    #[arg(long, default_value_t = 2048, help = "The browser's memory")]
    memory_mib: u32,

    #[arg(
        long,
        help = "The memory that the browser has for sure, 1024 by default or all of less; on a worker with `--memory-overcommit`, more browsers fit with less"
    )]
    memory_reserve_mib: Option<u32>,

    #[arg(
        long,
        default_value_t = 4096,
        help = "The size of the disk that takes the browser's writes"
    )]
    writable_mib: u32,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Clone)]
pub(crate) struct Secret {
    binding: SecretBinding,

    pub(crate) host: String,
}

pub(crate) fn secret(value: &str) -> Result<(String, Secret)> {
    let (name, secret) = parse::pair(value, "--secret", "NAME=SECRET@HOST")?;
    let (binding, host) = secret
        .rsplit_once('@')
        .ok_or_else(|| Error::invalid("--secret expects NAME=SECRET@HOST"))?;
    if host != "localhost" {
        edge::validate_host(host)?;
    }

    let secret = Secret {
        binding: binding.parse()?,
        host: host.to_owned(),
    };
    Ok((name.to_owned(), secret))
}

fn window_size(value: &str) -> Result<String> {
    let sides = value.split_once('x').and_then(|(width, height)| {
        Some((width.parse::<u16>().ok()?, height.parse::<u16>().ok()?))
    });
    match sides {
        Some((width, height))
            if (MIN_WINDOW_SIDE..=MAX_WIDTH).contains(&width)
                && (MIN_WINDOW_SIDE..=MAX_HEIGHT).contains(&height) =>
        {
            Ok(format!("{width}x{height}"))
        }
        _ => Err(Error::invalid(format!(
            "a window size is WIDTHxHEIGHT, from {MIN_WINDOW_SIDE}x{MIN_WINDOW_SIDE} to {MAX_WIDTH}x{MAX_HEIGHT}"
        ))),
    }
}

fn language(value: &str) -> Result<String> {
    let valid = value.len() <= MAX_LANGUAGE_BYTES
        && value
            .split('-')
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    if !valid {
        return Err(Error::invalid(format!(
            "invalid language {value:?}: a language is a tag such as de or de-DE"
        )));
    }
    Ok(value.to_owned())
}

pub(crate) async fn start(client: &Client, args: StartArgs, output: Output) -> Result<Instance> {
    let request = prepare(client, args, output).await?;
    let browser = create::start(client, request, output).await?;
    create::wait_ready(client, browser.id, START_TIMEOUT).await
}

// The request that starts the browser, once there is all that it needs.
pub(crate) async fn prepare(
    client: &Client,
    args: StartArgs,
    output: Output,
) -> Result<RunRequest> {
    let runtime = runtime::choose(client, args.runtime, false).await?;
    require_image(client, &args.image, runtime).await?;
    if let Some(profile) = &args.profile {
        let spec = VolumeSpec {
            name: profile.clone(),
            size_mib: PROFILE_MIB,
            uid: BROWSER_UID,
            gid: BROWSER_UID,
            filesystem: Filesystem::default(),
            runtime,
        };
        volume::ensure(client, spec, output).await?;
    }

    let request_id = args.request.announce("run", output);
    let run = run_spec(client, args, runtime).await?;
    Ok(RunRequest { request_id, run })
}

async fn require_image(client: &Client, name: &str, runtime: Runtime) -> Result<()> {
    let catalog: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
    if ready(&catalog, name, runtime).is_none() {
        return Err(Error::not_found(format!(
            "the project has no image {name} for the {runtime} runtime; `capsid browser build` makes it"
        )));
    }
    Ok(())
}

async fn run_spec(client: &Client, args: StartArgs, runtime: Runtime) -> Result<RunSpec> {
    let mut launch = Launch::new(args.image);
    launch.pull_policy = Some(PullPolicy::Never);
    launch.argv = args.url.into_iter().collect();
    launch.runtime = runtime;
    launch.screen = true;
    launch.readiness = Some(Probe::File {
        path: READY_FILE.to_owned(),
    });
    launch.egress = match &args.egress_policy {
        Some(policy) => egress::selection(client, policy).await?,
        None => args.egress.unwrap_or(EgressPolicy::Public),
    };
    launch.private_network = args.network.attachment();
    launch.checkpoint = args.checkpoint.settings();
    let sleeps = runtime == Runtime::Firecracker;
    let usual_reserve = sleeps.then_some(RESERVE_MIB.min(args.memory_mib));
    launch.resources = Resources {
        vcpus: args.cpus,
        memory_mib: args.memory_mib,
        memory_reserve_mib: args.memory_reserve_mib.or(usual_reserve),
        writable_mib: args.writable_mib,
        ..Resources::default()
    };
    if let Some(profile) = args.profile {
        launch.mounts = vec![VolumeMountRequest {
            volume: profile.to_string(),
            target: PROFILE_DIRECTORY.to_owned(),
            read_only: false,
        }];
    }

    for (index, directory) in args.extensions.iter().enumerate() {
        if !fs::try_exists(directory.join(EXTENSION_MANIFEST)).await? {
            return Err(Error::invalid(format!(
                "{} has no {EXTENSION_MANIFEST}, which every Chromium extension has",
                directory.display()
            )));
        }

        launch.bundles.push(Mount {
            bundle: client.import_bundle(directory).await?.id,
            target: format!("{EXTENSIONS_DIRECTORY}/{index}"),
        });
    }

    let settings = [
        (WINDOW_SIZE_VARIABLE, args.window_size),
        (TIME_ZONE_VARIABLE, args.timezone),
        (LANGUAGE_VARIABLE, args.language),
        (RECORD_VARIABLE, args.record.then(|| "1".to_owned())),
    ];
    for (variable, value) in settings {
        if let Some(value) = value {
            launch.environment.insert(variable.to_owned(), value);
        }
    }

    let mut hosts = BTreeMap::new();
    for (name, secret) in args.secrets {
        if hosts.insert(name.clone(), secret.host).is_some() {
            return Err(Error::invalid(format!("--secret names {name} twice")));
        }

        launch.secrets.files.insert(name, secret.binding);
    }

    if !hosts.is_empty() {
        launch
            .environment
            .insert(HOSTS_VARIABLE.to_owned(), serde_json::to_string(&hosts)?);
    }

    let run = RunSpec {
        sleep_after_ms: sleeps.then(|| millis(args.sleep_after)),
        ..RunSpec::new(args.name, launch)
    };
    run.validate()?;
    Ok(run)
}
