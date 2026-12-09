use std::{
    fmt,
    process::{Child, ExitStatus},
};

use crate::{Result, docker};

#[derive(Debug)]
pub enum Process {
    Child(Child),
    Container(docker::Container),
}

impl Process {
    pub fn id(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Container(container) => container.id(),
        }
    }

    pub fn try_wait(&mut self) -> Result<Option<Exit>> {
        match self {
            Self::Child(child) => Ok(child.try_wait()?.map(Exit::from)),
            Self::Container(container) => container.try_wait(),
        }
    }

    pub fn kill(&mut self) -> Result<()> {
        match self {
            Self::Child(child) => Ok(child.kill()?),
            Self::Container(container) => container.kill(),
        }
    }

    pub fn wait(&mut self) -> Result<Exit> {
        match self {
            Self::Child(child) => Ok(child.wait()?.into()),
            Self::Container(container) => container.wait(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exit {
    code: Option<i32>,
    description: String,
}

impl Exit {
    pub fn from_code(code: Option<i32>) -> Self {
        Self {
            description: code.map_or_else(
                || "exit status unknown".to_owned(),
                |code| format!("exit status: {code}"),
            ),
            code,
        }
    }

    pub fn exit_code(&self) -> Option<i32> {
        self.code
    }
}

impl From<ExitStatus> for Exit {
    fn from(status: ExitStatus) -> Self {
        Self {
            code: status.code(),
            description: status.to_string(),
        }
    }
}

impl fmt::Display for Exit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.description)
    }
}
