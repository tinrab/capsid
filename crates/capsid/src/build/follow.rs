use std::{collections::BTreeSet, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{Category, ErrorReport};
use capsid_error::Result;
use capsid_model::{
    api::{Creation, route},
    image::build::{Build, State},
    run::RunResponse,
};

use crate::{
    instance::{
        create::run_progress,
        logs::{self, Follow},
        terminal::Sink,
        wait_operation,
    },
    output::Output,
    wait::{self, Progress},
};

// A build may wait for room, or for others that use its cache, for as long as
// somebody waits for it.
const WAIT_TIMEOUT: Duration = Duration::from_hours(24 * 7);

struct Follower<'a> {
    client: &'a Client,

    output: Output,

    said: BTreeSet<String>,
}

pub(crate) async fn to_end(client: &Client, build: Build, output: Output) -> Result<Build> {
    let mut follower = Follower {
        client,
        output,
        said: BTreeSet::new(),
    };
    if let Some(creation) = follower.sandbox(&build).await?
        && let Err(error) = follower.show_output(creation).await
    {
        // The build's own state says how it ended.
        output.progress(format_args!(
            "the build's output ends here: {}",
            error.report()
        ));
    }
    follower.end(&build).await
}

impl Follower<'_> {
    fn say(&mut self, line: &str) {
        if self.said.insert(line.to_owned()) {
            self.output.progress(format_args!("build: {line}"));
        }
    }

    async fn look(&mut self, build: &Build) -> Result<Build> {
        let build: Build = self.client.get(&route::image_build(build.id())).await?;
        for note in &build.notes {
            self.say(note);
        }

        if let State::Waiting {
            reason: Some(reason),
        } = &build.state
        {
            self.say(reason);
        }
        Ok(build)
    }

    // Waits for the sandbox, which a build that failed before may not have.
    async fn sandbox(&mut self, build: &Build) -> Result<Option<Creation>> {
        let client = self.client;
        let run = route::run(build.run_request());
        wait::until_changed(
            client,
            WAIT_TIMEOUT,
            async || {
                let current = self.look(build).await?;
                if matches!(current.state, State::Waiting { .. }) {
                    return Ok(None);
                }

                let response: RunResponse = match client.get(&run).await {
                    Err(error) if error.category() == Category::NotFound => {
                        return Ok(current.state.finished().then_some(None));
                    }
                    response => response?,
                };
                match run_progress(response) {
                    Ok(Progress::Done(creation)) => Ok(Some(Some(creation))),
                    Ok(Progress::Pending(status)) => {
                        self.say(&status);
                        Ok(None)
                    }
                    Err(_) => Ok(Some(None)),
                }
            },
            || pending(build),
        )
        .await
    }

    async fn show_output(&self, creation: Creation) -> Result<()> {
        let attempt = creation.operation.attempt;
        let instance = creation.instance.id;
        wait_operation(self.client, creation.operation, self.output).await?;
        let options = Follow {
            offset: 0,
            serial: false,
            stop_on_interrupt: false,
            attempt,
            sink: Sink::Stderr,
            output: self.output,
        };
        let _: ExitCode = logs::follow(self.client, instance, options).await?;
        Ok(())
    }

    async fn end(&mut self, build: &Build) -> Result<Build> {
        wait::until_changed(
            self.client,
            WAIT_TIMEOUT,
            async || {
                let current = self.look(build).await?;
                Ok(current.state.finished().then_some(current))
            },
            || pending(build),
        )
        .await
    }
}

fn pending(build: &Build) -> String {
    format!("build {} goes on; see `capsid image builds`", build.id())
}
