use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
};

use capsid_client::Client;
use capsid_core::{IgnoreNotFound as _, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::image::build::{BuildRequest, Context, DOCKERFILE, Dockerfile, contexts_name};
use capsid_protocol::read_bounded;
use tempfile::TempDir;

use crate::{
    dataset,
    output::Output,
    tree::{self, Rules, Selection, docker_ignore::DockerIgnore},
};

const STANDARD: &str = "-";

const IGNORE_FILE: &str = ".dockerignore";

const MAX_DOCKERFILE_BYTES: u64 = MIB;

const KEPT_CONTEXTS: usize = 5;

// What a build reads from this machine.
pub(crate) struct Files {
    context: Option<Directory>,

    dockerfile: Recipe,
}

struct Directory {
    root: PathBuf,

    ignore: DockerIgnore,
}

enum Recipe {
    // Its path in the context.
    Inside(String),

    // A directory with it alone, for one that the context doesn't have.
    Apart(TempDir),
}

impl Files {
    // A Dockerfile without a context.
    pub(crate) fn alone(dockerfile: impl Read) -> Result<Self> {
        Ok(Self {
            context: None,
            dockerfile: Recipe::apart(dockerfile, None)?,
        })
    }

    pub(crate) fn find(context: &Path, dockerfile: Option<&Path>, with_git: bool) -> Result<Self> {
        let piped = |path: &Path| path.as_os_str() == STANDARD;
        if piped(context) {
            if dockerfile.is_some_and(|path| !piped(path)) {
                return Err(Error::invalid(
                    "a build without a context reads its Dockerfile from standard input; leave out --file",
                ));
            }
            return Self::alone(io::stdin().lock());
        }

        let root = fs::canonicalize(context)
            .map_err(|error| unreadable("the build context", context, error))?;
        let own = root.join(DOCKERFILE);
        let path = dockerfile.unwrap_or(&own);
        let (dockerfile, ignore) = if piped(path) {
            (Recipe::apart(io::stdin().lock(), None)?, None)
        } else {
            Recipe::find(&root, path)?
        };
        let ignore = match ignore {
            Some(ignore) => ignore,
            None => fs::read_to_string(root.join(IGNORE_FILE))
                .ignore_not_found()?
                .unwrap_or_default(),
        };
        let mut ignore = DockerIgnore::read(&ignore);
        if !with_git {
            ignore = ignore.without_git();
        }

        // BuildKit reads these in the sandbox, whatever the rules say.
        ignore.keep(IGNORE_FILE);
        if let Recipe::Inside(path) = &dockerfile {
            ignore.keep(path);
            ignore.keep(&format!("{path}{IGNORE_FILE}"));
        }
        Ok(Self {
            context: Some(Directory { root, ignore }),
            dockerfile,
        })
    }

    // Sends them for `request`, which then names them.
    pub(crate) async fn send(
        self,
        client: &Client,
        request: &mut BuildRequest,
        output: Output,
    ) -> Result<()> {
        request.dockerfile = match self.dockerfile {
            Recipe::Inside(path) => Dockerfile { path, bundle: None },
            Recipe::Apart(directory) => Dockerfile {
                path: DOCKERFILE.to_owned(),
                bundle: Some(client.import_bundle(directory.path()).await?.id),
            },
        };
        let Some(Directory { root, ignore }) = self.context else {
            return Ok(());
        };

        let dataset = contexts_name(&request.name)?;
        let source = tree::Source {
            root,
            selection: Selection {
                rules: Rules::Docker(ignore),
                ..Selection::default()
            },
            dataset: dataset.as_str().parse()?,
        };
        let version = tree::take(client, &source, output).await?.number;
        dataset::keep_newest(client, &source.dataset, KEPT_CONTEXTS).await?;
        request.context = Some(Context { dataset, version });
        Ok(())
    }
}

impl Recipe {
    // The Dockerfile at `path`, and the ignore file that it has of its own.
    fn find(root: &Path, path: &Path) -> Result<(Self, Option<String>)> {
        let ignore = fs::read_to_string(with_suffix(path, IGNORE_FILE)).ignore_not_found()?;
        if let Some(relative) = inside(root, path)? {
            return Ok((Self::Inside(relative), ignore));
        }

        let file = File::open(path).map_err(|error| unreadable("the Dockerfile", path, error))?;
        Ok((Self::apart(file, ignore.as_deref())?, ignore))
    }

    fn apart(dockerfile: impl Read, ignore: Option<&str>) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join(DOCKERFILE);
        fs::write(&path, read_bounded(dockerfile, MAX_DOCKERFILE_BYTES)?)?;
        if let Some(ignore) = ignore {
            fs::write(with_suffix(&path, IGNORE_FILE), ignore)?;
        }
        Ok(Self::Apart(directory))
    }
}

// The path of a Dockerfile in the context, or `None` for one outside it. A link
// may lead outside, so what it leads to is sent.
fn inside(root: &Path, dockerfile: &Path) -> Result<Option<String>> {
    let metadata = fs::symlink_metadata(dockerfile)
        .map_err(|error| unreadable("the Dockerfile", dockerfile, error))?;
    if metadata.is_symlink() {
        return Ok(None);
    }

    let path = fs::canonicalize(dockerfile)?;
    Ok(path
        .strip_prefix(root)
        .ok()
        .and_then(Path::to_str)
        .map(str::to_owned))
}

fn unreadable(what: &str, path: &Path, error: io::Error) -> Error {
    Error::invalid(format!("{what} {} can't be read", path.display())).with_source(error)
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut path = path.as_os_str().to_owned();
    path.push(suffix);
    path.into()
}
