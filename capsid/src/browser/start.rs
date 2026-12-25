use std::{collections::BTreeMap, time::Duration};

use capsid_client::Client;
use capsid_core::{Category, millis, units::KIB};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, Launch, Name, PullPolicy, Resources, RunSpec, Runtime, Validate as _,
    VolumeMountRequest,
    api::route,
    edge,
    image::ImageInspection,
    volume::{Filesystem, Spec as VolumeSpec},
};
use capsid_protocol::{Probe, secrets::SecretBinding};
use clap::Args;

use crate::{
    browser::build::NAME,
    cli::{RequestArgs, parse},
    egress,
    instance::create,
    output::Output,
    volume,
};

// The driver's socket, which is there once it holds a connection to Chromium.
const READY_FILE: &str = "/run/browser/driver.sock";

const PROFILE_DIRECTORY: &str = "/home/browser/profile";

const PROFILE_MIB: u64 = 4 * KIB;

// The user that Chromium runs as.
const BROWSER_UID: u32 = 1000;

// Tells the program that types secrets which host each is for.
const HOSTS_VARIABLE: &str = "BROWSER_SECRETS";

const START_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Args)]
pub(crate) struct StartArgs {
    #[arg(help = "A name for the browser's sandbox")]
    pub(crate) name: Name,

    #[arg(help = "The page to open")]
    pub(crate) url: Option<String>,

    #[arg(long, default_value = NAME, help = "The browser's image, from `capsid browser build`")]
    pub(crate) image: String,

    #[arg(
        long,
        value_name = "VOLUME",
        help = "Keep cookies, logins, and history in this volume, which one browser at a time mounts; Capsid creates it if it's missing"
    )]
    pub(crate) profile: Option<Name>,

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

    #[arg(
        long,
        value_parser = parse::duration,
        default_value = "10m",
        help = "Sleep after this long with nobody connected and no code running"
    )]
    pub(crate) sleep_after: Duration,

    #[arg(long, default_value_t = 2, help = "The browser's virtual CPUs")]
    pub(crate) cpus: u8,

    #[arg(long, default_value_t = 2048, help = "The browser's memory")]
    pub(crate) memory_mib: u32,

    #[arg(
        long,
        default_value_t = 4096,
        help = "The size of the disk that takes the browser's writes"
    )]
    pub(crate) writable_mib: u32,

    #[command(flatten)]
    pub(crate) request: RequestArgs,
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

pub(crate) async fn start(client: &Client, args: StartArgs, output: Output) -> Result<Instance> {
    require_image(client, &args.image).await?;
    if let Some(profile) = &args.profile {
        let spec = VolumeSpec {
            name: profile.clone(),
            size_mib: PROFILE_MIB,
            uid: BROWSER_UID,
            gid: BROWSER_UID,
            filesystem: Filesystem::default(),
            runtime: Runtime::Firecracker,
        };
        volume::ensure(client, spec, output).await?;
    }

    let request_id = args.request.announce("run", output);
    let run = run_spec(client, args).await?;
    let browser = create::start(client, request_id, run, output).await?;
    create::wait_ready(client, browser.id, START_TIMEOUT).await
}

async fn require_image(client: &Client, name: &str) -> Result<()> {
    match client.get::<ImageInspection>(&route::image(name)).await {
        Err(error) if error.category() == Category::NotFound => Err(Error::not_found(format!(
            "the project has no image {name}; `capsid browser build` makes it"
        ))),
        found => Ok(found.map(drop)?),
    }
}

async fn run_spec(client: &Client, args: StartArgs) -> Result<RunSpec> {
    let mut launch = Launch::new(args.image);
    launch.pull_policy = Some(PullPolicy::Never);
    launch.argv = args.url.into_iter().collect();
    launch.screen = true;
    launch.readiness = Some(Probe::File {
        path: READY_FILE.to_owned(),
    });
    launch.egress = match &args.egress_policy {
        Some(policy) => egress::selection(client, policy).await?,
        None => args.egress.unwrap_or(EgressPolicy::Public),
    };
    launch.resources = Resources {
        vcpus: args.cpus,
        memory_mib: args.memory_mib,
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
        sleep_after_ms: Some(millis(args.sleep_after)),
        ..RunSpec::new(args.name, launch)
    };
    run.validate()?;
    Ok(run)
}
