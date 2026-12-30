use capsid_error::Result;
use capsid_model::{
    Launch, RunSpec, Validate, bundle,
    dataset::{Mount, Selected},
    image::{
        BUILD_IMAGE,
        build::{BuildRequest, Context},
    },
};
use capsid_protocol::secrets::{DIRECTORY, Delivery, MAX_FILES, OnChange, SecretBinding};
use capsid_store::ControllerStore;

// The dataset to which each build of a project writes its image.
pub(crate) const IMAGES: &str = "build-out";

// The image in a version of it.
pub(crate) const ARCHIVE: &str = "image.tar";

// The end of BuildKit's output in one without an image.
pub(crate) const FAILURE: &str = "failure.txt";

const CONTEXT: &str = "/context";

const DOCKERFILE: &str = "/dockerfile";

const OUTPUT: &str = "/out";

// Tells the build image's wrapper which secret file has the password of which
// registry and user, in a line for each.
const LOGINS: &str = "BUILD_LOGINS";

const NAME_DIGITS: usize = 8;

// What starts the sandbox of a build, but for its cache, which is found when it
// starts.
pub struct Sandbox {
    pub run: RunSpec,

    pub notes: Vec<String>,
}

impl Sandbox {
    pub fn compose(store: &ControllerStore, request: &BuildRequest) -> Result<Self> {
        request.validate()?;
        let mut launch = Launch::new(BUILD_IMAGE.to_owned());
        launch.argv = arguments(request);
        launch.runtime = request.runtime;
        launch.resources = request.resources.clone();
        launch.egress = request.egress.clone();
        launch.containers = true;
        launch.lifetime_ms = Some(request.timeout_ms());
        launch.secrets = secrets(request);
        let notes = bring_logins(store, &mut launch)?;
        if let Some(Context { dataset, version }) = &request.context {
            launch.datasets.push(Mount {
                dataset: dataset.clone(),
                version: Selected::Version(*version),
                target: CONTEXT.to_owned(),
                writable: false,
                pinned: None,
            });
        }

        launch
            .datasets
            .push(format!("{IMAGES}:new={OUTPUT}").parse()?);
        if let Some(bundle) = &request.dockerfile.bundle {
            launch.bundles.push(bundle::Mount {
                bundle: bundle.clone(),
                target: DOCKERFILE.to_owned(),
            });
        }

        let id = request.request_id.to_string();
        let name = format!("build-{}", &id[id.len() - NAME_DIGITS..]);
        Ok(Self {
            run: RunSpec {
                auto_remove: true,
                ..RunSpec::new(name.parse()?, launch)
            },
            notes,
        })
    }
}

fn secret_file(id: &str) -> String {
    format!("secret.{id}")
}

const SSH_FILE: &str = "ssh";

fn secrets(request: &BuildRequest) -> Delivery {
    let mut delivery = Delivery::default();
    for (id, binding) in &request.secrets {
        delivery.files.insert(secret_file(id), binding.clone());
    }

    if let Some(binding) = &request.ssh {
        delivery.files.insert(SSH_FILE.to_owned(), binding.clone());
    }
    delivery
}

// Gives BuildKit the project's registry logins, as many as a sandbox has files
// for.
fn bring_logins(store: &ControllerStore, launch: &mut Launch) -> Result<Vec<String>> {
    let room = MAX_FILES - launch.secrets.files.len();
    let mut notes = Vec::new();
    let mut lines = Vec::new();
    for (number, login) in store.list_registry_logins()?.into_iter().enumerate() {
        if number >= room {
            notes.push(format!(
                "the build has no login for {}: a sandbox takes at most {MAX_FILES} secrets",
                login.registry
            ));
            continue;
        }

        let file = format!("login.{number}");
        lines.push(format!("{file} {} {}", login.registry, login.username));
        launch.secrets.files.insert(
            file,
            SecretBinding {
                secret: login.secret,
                revision: None,
                on_change: OnChange::default(),
            },
        );
    }

    if !lines.is_empty() {
        launch
            .environment
            .insert(LOGINS.to_owned(), lines.join("\n"));
    }
    Ok(notes)
}

// What the wrapper passes on to `buildctl build`.
fn arguments(request: &BuildRequest) -> Vec<String> {
    let dockerfile = &request.dockerfile;
    let directory = match dockerfile.bundle {
        Some(_) => DOCKERFILE,
        None => CONTEXT,
    };
    let mut argv: Vec<String> = ["/bin/capsid-build", "--progress=plain"]
        .map(str::to_owned)
        .into();
    let mut option = |name: &str, value: String| argv.extend([format!("--{name}"), value]);
    option("frontend", "dockerfile.v0".to_owned());
    option("local", format!("context={CONTEXT}"));
    option("local", format!("dockerfile={directory}"));
    option("opt", format!("filename={}", dockerfile.path));
    if let Some(target) = &request.target {
        option("opt", format!("target={target}"));
    }

    for (name, value) in &request.arguments {
        option("opt", format!("build-arg:{name}={value}"));
    }

    if request.pull {
        option("opt", "image-resolve-mode=pull".to_owned());
    }

    for id in request.secrets.keys() {
        option(
            "secret",
            format!("id={id},src={DIRECTORY}/{}", secret_file(id)),
        );
    }

    if request.ssh.is_some() {
        option("ssh", format!("default={DIRECTORY}/{SSH_FILE}"));
    }

    option("output", format!("type=oci,dest={OUTPUT}/{ARCHIVE}"));
    if request.no_cache {
        argv.push("--no-cache".to_owned());
    }
    argv
}
