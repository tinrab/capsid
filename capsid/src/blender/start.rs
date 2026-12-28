use std::{
    num::NonZeroU8,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, Launch, Name, RequestId, Resources, RunSpec, Runtime, Validate as _,
    api::{RunRequest, route},
    bundle::Mount,
    gpu,
};
use capsid_protocol::Probe;
use clap::Args;
use tokio::fs;

use crate::{
    blender::{
        IMAGE, OFFLINE, WORKING_DIRECTORY,
        exec::{self, Code},
    },
    cli::{RequestArgs, parse},
    egress,
    instance::create,
    output::Output,
    runtime,
};

// Where Blender is in `IMAGE`, which doesn't have it on its path.
const PROGRAM: &str = "/usr/local/blender/blender";

const GUEST: &str = "/opt/capsid-blender";

const START: &str = "/opt/capsid-blender/start";

const GUEST_FILES: [(&str, &str); 3] = [
    ("client.py", include_str!("guest/client.py")),
    ("server.py", include_str!("guest/server.py")),
    ("start", include_str!("guest/start")),
];

// Where Blender takes code, once it has opened its scene.
const READY_FILE: &str = "/var/lib/capsid-blender/socket";

const START_TIMEOUT: Duration = Duration::from_secs(120);

const USUAL_SLEEP_DELAY: Duration = Duration::from_mins(10);

#[derive(Args)]
pub(crate) struct StartArgs {
    #[arg(help = "A name for the sandbox")]
    name: Name,

    #[arg(
        value_name = "FILE.blend",
        help = "A file to copy to /work and open; Blender's usual scene by default"
    )]
    scene: Option<PathBuf>,

    #[arg(long, default_value = "2", help = "The sandbox's virtual CPUs")]
    cpus: NonZeroU8,

    #[arg(long, default_value_t = 2048, help = "The sandbox's memory")]
    memory_mib: u32,

    #[arg(
        long,
        default_value_t = 2048,
        help = "The size of the disk that takes the sandbox's writes"
    )]
    writable_mib: u32,

    #[arg(
        long,
        help = "GPUs, such as any or h100-80gb:1; the sandbox then takes gVisor"
    )]
    gpu: Option<gpu::Request>,

    #[arg(
        long,
        help = "The runtime; firecracker by default, or gvisor with --gpu or if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[arg(
        long,
        help = "What the sandbox may reach; `none` by default, and Blender then runs in offline mode"
    )]
    pub(crate) egress: Option<EgressPolicy>,

    #[arg(
        long,
        conflicts_with = "egress",
        help = "The egress policy of the sandbox, by name or ID:REVISION"
    )]
    pub(crate) egress_policy: Option<String>,

    #[arg(
        long,
        default_value = IMAGE,
        hide_default_value = true,
        help = "An image that has Blender; one with Blender 5.3.1 by default"
    )]
    image: String,

    #[arg(
        long,
        help = "The path of Blender in the image; with another image, `blender` on its PATH by default"
    )]
    program: Option<String>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "Sleep after this long with no code running; 10m by default, and never under gVisor, which can't"
    )]
    sleep_after: Option<Duration>,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(client: &Client, args: StartArgs, output: Output) -> Result<ExitCode> {
    let scene = args.scene.clone();
    if let Some(scene) = &scene
        && !fs::metadata(scene).await?.is_file()
    {
        return Err(Error::invalid(format!(
            "{} is no .blend file",
            scene.display()
        )));
    }

    let request = prepare(client, args, output).await?;
    let blender = create::start(client, request, output).await?;
    let blender = create::wait_ready(client, blender.id, START_TIMEOUT).await?;
    if let Some(scene) = scene {
        open(client, &blender, &scene).await?;
    }

    output.line(&blender, &blender.spec.name)?;
    Ok(ExitCode::SUCCESS)
}

async fn open(client: &Client, blender: &Instance, scene: &Path) -> Result<()> {
    let name = scene
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::invalid(format!("{} has no UTF-8 name", scene.display())))?;
    let path = format!("{WORKING_DIRECTORY}/{name}");
    client
        .copy_into(
            &route::instance_files(blender.id),
            RequestId::new(),
            Some(blender.attempt),
            scene,
            path.clone().into_bytes(),
        )
        .await?;

    // A string in JSON is one in Python too.
    let path = serde_json::to_string(&path)?;
    let code = Code {
        text: format!("bpy.ops.wm.open_mainfile(filepath={path})"),
        timeout: exec::DEFAULT_TIMEOUT,
        look: Vec::new(),
    };
    let answer = exec::finish(client, blender, code).await?;
    match answer.error {
        Some(error) => Err(Error::invalid(format!(
            "{} runs, but Blender can't open {name}: {error}",
            blender.spec.name
        ))),
        None => Ok(()),
    }
}

// The request that starts Blender, once there is all that it needs.
pub(crate) async fn prepare(
    client: &Client,
    args: StartArgs,
    output: Output,
) -> Result<RunRequest> {
    let request_id = args.request.announce("run", output);
    let runtime = match args.runtime {
        Some(runtime) => runtime,
        None => runtime::usual(client, args.gpu.is_some()).await?,
    };
    let egress = match &args.egress_policy {
        Some(policy) => egress::selection(client, policy).await?,
        None => args.egress.unwrap_or(EgressPolicy::None),
    };
    let program = args.program.unwrap_or_else(|| {
        let usual = if args.image == IMAGE {
            PROGRAM
        } else {
            "blender"
        };
        usual.to_owned()
    });

    let mut launch = Launch::new(args.image);
    launch.entrypoint = Some("/bin/sh".to_owned());
    launch.argv = vec![START.to_owned(), program];
    if egress == EgressPolicy::None {
        launch.argv.push(OFFLINE.to_owned());
    }

    launch.bundles = vec![guest_files(client).await?];
    launch.readiness = Some(Probe::File {
        path: READY_FILE.to_owned(),
    });
    launch.runtime = runtime;
    launch.egress = egress;
    launch.resources = Resources {
        vcpus: args.cpus.get(),
        memory_mib: args.memory_mib,
        writable_mib: args.writable_mib,
        gpu: args.gpu,
        ..Resources::default()
    };

    let usual_sleep = (runtime == Runtime::Firecracker).then_some(USUAL_SLEEP_DELAY);
    let run = RunSpec {
        sleep_after_ms: args.sleep_after.or(usual_sleep).map(millis),
        ..RunSpec::new(args.name, launch)
    };
    run.validate()?;
    Ok(RunRequest { request_id, run })
}

async fn guest_files(client: &Client) -> Result<Mount> {
    let directory = tempfile::tempdir()?;
    for (name, content) in GUEST_FILES {
        fs::write(directory.path().join(name), content).await?;
    }

    Ok(Mount {
        bundle: client.import_bundle(directory.path()).await?.id,
        target: GUEST.to_owned(),
    })
}
