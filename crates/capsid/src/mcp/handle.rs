use std::{
    error,
    fmt::{self, Display},
    str::FromStr,
};

use capsid_error::{Error, Result};
use capsid_model::{CheckpointId, InstanceId, OperationId, RequestId};

// What something that a tool started is found by. It holds all there is to
// know, so nothing is stored for it, and it gives no rights: a call with it acts
// as its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Handle {
    Command {
        sandbox: InstanceId,

        request: RequestId,

        // Where its output was read to.
        offset: u64,
    },

    Run(RequestId),

    Browser(RequestId),

    Blender(RequestId),

    // A stop or a removal.
    Change(OperationId),

    // The creation or the removal of a checkpoint.
    Checkpoint(CheckpointId),

    Restore {
        checkpoint: CheckpointId,

        operation: OperationId,
    },

    Fork(RequestId),

    // An image of a sandbox.
    Commit(RequestId),

    // An image of a Dockerfile.
    Build(RequestId),

    Code {
        browser: InstanceId,

        request: RequestId,

        // Whether the answer comes with a picture of the screen.
        picture: bool,
    },

    Question {
        browser: InstanceId,

        request: RequestId,
    },

    // Code in Blender.
    Script {
        blender: InstanceId,

        request: RequestId,
    },
}

const PICTURE: &str = "picture";

impl Handle {
    // The command that does the work, if one does.
    pub(crate) fn command(self) -> Option<(InstanceId, RequestId)> {
        match self {
            Self::Command {
                sandbox, request, ..
            } => Some((sandbox, request)),
            Self::Code {
                browser, request, ..
            }
            | Self::Question { browser, request } => Some((browser, request)),
            Self::Script { blender, request } => Some((blender, request)),
            _ => None,
        }
    }
}

impl Display for Handle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Command {
                sandbox,
                request,
                offset,
            } => write!(formatter, "command/{sandbox}/{request}/{offset}"),
            Self::Run(request) => write!(formatter, "sandbox/{request}"),
            Self::Browser(request) => write!(formatter, "browser/{request}"),
            Self::Blender(request) => write!(formatter, "blender/{request}"),
            Self::Change(operation) => write!(formatter, "change/{operation}"),
            Self::Checkpoint(checkpoint) => write!(formatter, "checkpoint/{checkpoint}"),
            Self::Restore {
                checkpoint,
                operation,
            } => write!(formatter, "restore/{checkpoint}/{operation}"),
            Self::Fork(request) => write!(formatter, "fork/{request}"),
            Self::Commit(request) => write!(formatter, "commit/{request}"),
            Self::Build(request) => write!(formatter, "build/{request}"),
            Self::Code {
                browser,
                request,
                picture,
            } => {
                write!(formatter, "code/{browser}/{request}")?;
                if *picture {
                    write!(formatter, "/{PICTURE}")?;
                }
                Ok(())
            }
            Self::Question { browser, request } => {
                write!(formatter, "question/{browser}/{request}")
            }
            Self::Script { blender, request } => write!(formatter, "script/{blender}/{request}"),
        }
    }
}

impl FromStr for Handle {
    type Err = Error;

    fn from_str(handle: &str) -> Result<Self> {
        let parts: Vec<_> = handle.trim().split('/').collect();
        Ok(match parts.as_slice() {
            ["command", sandbox, request, offset] => Self::Command {
                sandbox: part(sandbox)?,
                request: part(request)?,
                offset: part(offset)?,
            },
            ["sandbox", request] => Self::Run(part(request)?),
            ["browser", request] => Self::Browser(part(request)?),
            ["blender", request] => Self::Blender(part(request)?),
            ["change", operation] => Self::Change(part(operation)?),
            ["checkpoint", checkpoint] => Self::Checkpoint(part(checkpoint)?),
            ["restore", checkpoint, operation] => Self::Restore {
                checkpoint: part(checkpoint)?,
                operation: part(operation)?,
            },
            ["fork", request] => Self::Fork(part(request)?),
            ["commit", request] => Self::Commit(part(request)?),
            ["build", request] => Self::Build(part(request)?),
            ["code", browser, request, picture @ ..] if matches!(picture, [] | [PICTURE]) => {
                Self::Code {
                    browser: part(browser)?,
                    request: part(request)?,
                    picture: !picture.is_empty(),
                }
            }
            ["question", browser, request] => Self::Question {
                browser: part(browser)?,
                request: part(request)?,
            },
            ["script", blender, request] => Self::Script {
                blender: part(blender)?,
                request: part(request)?,
            },
            _ => return Err(Error::not_found(UNKNOWN)),
        })
    }
}

const UNKNOWN: &str = "this is no handle; pass one as a tool returned it";

fn part<T: FromStr<Err: error::Error + Send + Sync + 'static>>(part: &str) -> Result<T> {
    part.parse()
        .map_err(|error| Error::not_found(UNKNOWN).with_source(error))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing;

    use super::*;

    #[test]
    fn test_a_handle_reads_back_and_a_damaged_one_is_not_found() -> testing::Result {
        let (sandbox, request) = (InstanceId::new(), RequestId::new());
        let handles = [
            Handle::Command {
                sandbox,
                request,
                offset: 70_000,
            },
            Handle::Run(request),
            Handle::Browser(request),
            Handle::Blender(request),
            Handle::Change(OperationId::new()),
            Handle::Checkpoint(CheckpointId::new()),
            Handle::Restore {
                checkpoint: CheckpointId::new(),
                operation: OperationId::new(),
            },
            Handle::Fork(request),
            Handle::Commit(request),
            Handle::Build(request),
            Handle::Code {
                browser: sandbox,
                request,
                picture: true,
            },
            Handle::Code {
                browser: sandbox,
                request,
                picture: false,
            },
            Handle::Question {
                browser: sandbox,
                request,
            },
            Handle::Script {
                blender: sandbox,
                request,
            },
        ];
        for handle in handles {
            let text = handle.to_string();
            assert_eq!(text.parse::<Handle>()?, handle);
            let cut = text.rsplit_once('/').ok_or("a handle has parts")?.0;
            assert!(matches!(
                format!("{cut}/x").parse::<Handle>(),
                Err(error) if error.is_not_found()
            ));
        }
        Ok(())
    }
}
