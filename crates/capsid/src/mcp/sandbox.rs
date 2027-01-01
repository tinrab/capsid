use std::time::Duration;

use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Instance, InstanceId, Name, Operation, OperationId, RequestId, Validate as _,
    api::{RunRequest, route},
    fork::{Fork, ForkRequest},
    run::RunResponse,
};
use clap::Parser;
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{
    fork,
    instance::{
        self, Change,
        command::{self, Command},
        create::{self, RunArgs},
        shell,
    },
    mcp::{Call, QUIET, Tools, handle::Handle, input, request_id},
    sleep,
    wait::Progress,
};

// A command line for `capsid run`, so a tool starts a sandbox exactly as
// `capsid run -d` would.
#[derive(Parser)]
#[command(no_binary_name = true)]
struct RunLine {
    #[command(flatten)]
    run: RunArgs,
}

#[derive(Serialize)]
pub(crate) struct Started {
    name: Name,

    id: InstanceId,

    attempt: AttemptId,

    #[serde(skip_serializing_if = "Option::is_none")]
    sleep_after_ms: Option<u64>,
}

#[derive(Serialize)]
pub(crate) struct Forks {
    names: Vec<Name>,
}

#[tool_router(router = sandbox_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "Start a sandbox",
        description = "Start a sandbox from an image. Returns its name, ID, and attempt once it runs. With `sleep_after_ms` in the answer, it sleeps after that long without a call or a connection, and the next call wakes it with its memory and files. Use this before any other sandbox_ or fs_ tool. It has a network only if the person who set up this server allowed one.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn sandbox_run(
        &self,
        Parameters(input): Parameters<input::Run>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::run_sandbox)
            .await
    }

    #[tool(
        title = "List sandboxes",
        description = "List the sandboxes of the project, with their names, IDs, and states.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn sandbox_list(&self, extensions: Extensions) -> CallToolResult {
        self.answer(&extensions, (), Call::list_sandboxes).await
    }

    #[tool(
        title = "Describe a sandbox",
        description = "Describe one sandbox in full: its launch settings, state, attempt, and worker.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn sandbox_inspect(
        &self,
        Parameters(input): Parameters<input::Sandbox>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::inspect).await
    }

    #[tool(
        title = "Run a command",
        description = "Run a command in a running sandbox. Returns its exit, and the last 32 KiB of stdout and of stderr; `lost` counts the bytes cut before them. While it runs, the answer has its output so far and a handle, with which wait returns what it writes next. It has no time limit unless timeout_ms sets one, so it can also be a server that runs on; until it ends or is cancelled, it keeps the sandbox awake.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn sandbox_exec(
        &self,
        Parameters(input): Parameters<input::Exec>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::exec).await
    }

    #[tool(
        title = "Stop a sandbox",
        description = "Stop a sandbox. Its files stay, and checkpoint_restore or the CLI's capsid start can bring it back.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn sandbox_stop(
        &self,
        Parameters(input): Parameters<input::Change>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::stop).await
    }

    #[tool(
        title = "Remove a sandbox",
        description = "Remove a sandbox, stopping it first if it runs. Its files are gone.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn sandbox_remove(
        &self,
        Parameters(input): Parameters<input::Change>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::remove_sandbox)
            .await
    }

    #[tool(
        title = "Fork a sandbox",
        description = "Start copies of a running sandbox, with its processes, memory, and files, and keep it running. Returns the forks' names. Use it to try several approaches from the same state.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn sandbox_fork(
        &self,
        Parameters(input): Parameters<input::Fork>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::fork_sandbox)
            .await
    }
}

impl Call {
    async fn run_sandbox(self, input: input::Run) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request_id = request_id(input.request_id.as_deref())?;
        let has_program = !input.command.is_empty() || input.entrypoint.is_some();
        if input.image_command && has_program {
            return Err(Error::invalid(
                "image_command goes without command and entrypoint",
            ));
        }

        let idles = !input.image_command && !has_program;
        let line = run_line(input, self.settings.image.as_deref(), request_id)?;
        let mut line = RunLine::try_parse_from(line).map_err(|error| {
            Error::invalid("the sandbox's settings are invalid").with_source(error)
        })?;
        line.run.egress.clone_from(&self.settings.egress);
        let mut request = create::prepare(&self.client, line.run, QUIET).await?;
        let run = &mut request.run;
        if idles {
            shell::idle(&mut run.launch);
        }

        run.sleep_after_ms = sleep::after_ms(self.settings.sleep_after, &run.launch);
        run.validate()?;
        self.submit(&request).await?;
        self.settle(Handle::Run(request_id), deadline).await
    }

    // Asks for the run, which goes on by itself.
    pub(crate) async fn submit(&self, request: &RunRequest) -> Result<()> {
        let _: RunResponse = self.client.post(route::RUNS, request).await?;
        Ok(())
    }

    pub(crate) async fn started_run(&self, request: RequestId) -> Result<Progress<Started>> {
        Ok(self.launched(request).await?.map(|instance| Started {
            name: instance.spec.name,
            id: instance.id,
            attempt: instance.attempt,
            sleep_after_ms: instance.spec.sleep_after_ms,
        }))
    }

    // The sandbox of a run once it was launched.
    pub(crate) async fn launched(&self, request: RequestId) -> Result<Progress<Instance>> {
        let response: RunResponse = self.client.get(&route::run(request)).await?;
        let creation = match create::run_progress(response)? {
            Progress::Done(creation) => creation,
            Progress::Pending(status) => return Ok(Progress::Pending(status)),
        };
        let operation = self
            .client
            .get(&route::operation(creation.operation.id))
            .await?;
        match instance::operation_progress(&self.client, operation).await? {
            Progress::Done(operation) => {
                let instance = route::instance(operation.instance);
                Ok(Progress::Done(self.client.get(&instance).await?))
            }
            Progress::Pending(status) => Ok(Progress::Pending(status)),
        }
    }

    async fn list_sandboxes(self, (): ()) -> Result<Vec<Value>> {
        let instances: Vec<Instance> = self.client.list(route::INSTANCES).await?;
        Ok(instances
            .iter()
            .map(|instance| {
                json!({
                    "name": instance.spec.name,
                    "id": instance.id,
                    "state": instance.observed,
                })
            })
            .collect())
    }

    async fn inspect(self, input: input::Sandbox) -> Result<Value> {
        Ok(self.client.get(&route::instance(&input.sandbox)).await?)
    }

    async fn exec(self, input: input::Exec) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = request_id(input.request_id.as_deref())?;
        let sandbox = self.wake(&input.sandbox).await?;
        let command = Command {
            argv: input.command,
            workdir: input.workdir,
            user: input.user,
            env: input.env,
            timeout: input.timeout_ms.map(Duration::from_millis),
        };
        command::start(&self.client, &sandbox, request, command).await?;
        let handle = Handle::Command {
            sandbox: sandbox.id,
            request,
            offset: 0,
        };
        self.settle(handle, deadline).await
    }

    async fn stop(self, input: input::Change) -> Result<Vec<ContentBlock>> {
        self.change(input, Change::Stop).await
    }

    async fn remove_sandbox(self, input: input::Change) -> Result<Vec<ContentBlock>> {
        self.change(input, Change::Remove { force: true }).await
    }

    async fn change(&self, input: input::Change, change: Change) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = request_id(input.request_id.as_deref())?;
        let operation =
            instance::request_change(&self.client, &input.sandbox, change, request, None).await?;
        self.settle(Handle::Change(operation.id), deadline).await
    }

    pub(crate) async fn changed(&self, operation: OperationId) -> Result<Progress<Value>> {
        let operation: Operation = self.client.get(&route::operation(operation)).await?;
        let progress = instance::operation_progress(&self.client, operation).await?;
        Ok(progress.map(|operation| json!({ "id": operation.instance })))
    }

    async fn fork_sandbox(self, input: input::Fork) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request_id = request_id(input.request_id.as_deref())?;
        let names = fork_names(&input.sandbox, input.count, request_id)?;
        let route = route::instance_fork(&input.sandbox);
        self.fork(&route, names, request_id, deadline).await
    }

    pub(crate) async fn fork(
        &self,
        route: &str,
        names: Vec<Name>,
        request_id: RequestId,
        deadline: Instant,
    ) -> Result<Vec<ContentBlock>> {
        let request = ForkRequest {
            request_id,
            names,
            placement: None,
            network: None,
            append_ledgers: Vec::new(),
            queued: false,
        };
        let _: Fork = self.client.post(route, &request).await?;
        self.settle(Handle::Fork(request_id), deadline).await
    }

    pub(crate) async fn forked(&self, request: RequestId) -> Result<Progress<Forks>> {
        let fork: Fork = self.client.get(&route::fork(request)).await?;
        Ok(match fork::settled(fork)? {
            Some(fork) => Progress::Done(Forks {
                names: fork.request.names,
            }),
            None => Progress::Pending("waiting for the forks to run".into()),
        })
    }
}

// Names that a retry repeats: the source's, the request's first eight hex
// digits, and a number.
pub(crate) fn fork_names(
    source: &str,
    count: Option<u16>,
    request: RequestId,
) -> Result<Vec<Name>> {
    let count = count.unwrap_or(1);
    if count == 0 {
        return Err(Error::invalid("count is at least 1"));
    }

    let simple = request.as_uuid().simple().to_string();
    let prefix = simple.get(..8).unwrap_or(&simple);
    (1..=count)
        .map(|number| Ok(format!("{source}-{prefix}-{number}").parse()?))
        .collect()
}

fn run_line(
    input: input::Run,
    usual_image: Option<&str>,
    request_id: RequestId,
) -> Result<Vec<String>> {
    let image = input
        .image
        .or_else(|| usual_image.map(str::to_owned))
        .ok_or_else(|| {
            Error::invalid("name an image, since the person who set up this server chose none")
        })?;
    let mut line = vec!["--detach".to_owned(), format!("--request-id={request_id}")];
    let options = [
        ("--name", input.name),
        ("--entrypoint", input.entrypoint),
        ("--workdir", input.workdir),
        ("--user", input.user),
        ("--cpus", input.cpus.map(|cpus| cpus.to_string())),
        ("--memory-mib", input.memory_mib.map(|mib| mib.to_string())),
        (
            "--memory-reserve-mib",
            input.memory_reserve_mib.map(|mib| mib.to_string()),
        ),
        (
            "--writable-mib",
            input.writable_mib.map(|mib| mib.to_string()),
        ),
    ];
    for (flag, value) in options {
        line.extend(value.map(|value| format!("{flag}={value}")));
    }

    line.extend(input.env.iter().map(|pair| format!("--env={pair}")));
    line.extend([image, "--".to_owned()]);
    line.extend(input.command);
    Ok(line)
}
