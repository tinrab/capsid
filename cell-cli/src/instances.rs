use std::{
    io::{self, Write},
    process::ExitCode,
    time::{Duration, Instant},
};

use cell::{
    api::{self, CreateRequest, ExecRequest, InstanceRequest, RunRequest},
    client::Client,
    domain::{
        Attempt, AttemptId, Instance, InstanceSpec, Isolation, Launch, ObservedState, Operation,
        OperationKind, OperationState, RequestId, Resources, RunSpec, Source, StartupStage,
    },
    error::{Category, Error},
    runs::RunState,
    store::Creation,
};
use cell_protocol::{ExecState, ExitOutcome, GuestResult};

use super::{
    Commands, RunArgs, copy, egress, output, parse_environment, print_json, private_network,
    secret, terminal,
};
use crate::{images::wait_run, volumes::volume_path};

pub(crate) async fn run(command: Commands, client: Client) -> io::Result<ExitCode> {
    match command {
        Commands::Run(args) => {
            let RunArgs {
                template,
                worker,
                name,
                prepared,
                image,
                pull_policy,
                entrypoint,
                environment,
                secret_environment,
                ledgers,
                working_directory,
                user,
                stop_signal,
                readiness_http,
                readiness_file,
                published_ports,
                mounts,
                workspaces,
                network,
                private_services,
                allowed_services,
                egress,
                egress_policy,
                detach,
                auto_remove,
                restart,
                request_id,
                memory_mib,
                writable_mib,
                cpus,
                gpus,
                runtime,
                isolation,
                argv,
            } = *args;
            cell::domain::VolumeMountRequest::validate_all(&mounts)?;
            let egress = match egress_policy {
                Some(selector) => egress::selection(&client, &selector).await?,
                None => egress,
            };
            cell::domain::WorkspaceMountRequest::validate_all(&workspaces)?;
            let private_network =
                private_network::attachment(&client, network, private_services, allowed_services)
                    .await?;
            let request_id = request_id.unwrap_or_else(RequestId::new);
            let name = name.unwrap_or_else(|| format!("cell-{request_id}"));
            eprintln!("request {request_id}: resolving application image");
            let environment = parse_environment(environment)?;
            let secret_environment = secret::parse_bindings(secret_environment)?;
            cell::domain::validate_secret_bindings(&secret_environment, &environment)?;
            cell::domain::ledger::Binding::validate_all(&ledgers)?;
            cell::domain::PublishedPort::validate_all(&published_ports)?;
            restart.validate(auto_remove)?;
            let readiness = match (readiness_http, readiness_file) {
                (Some(value), _) => Some(cell_protocol::ReadinessProbe::http(&value)?),
                (_, Some(path)) => Some(cell_protocol::ReadinessProbe::File { path }),
                _ => None,
            };
            if let Some(probe) = &readiness {
                probe.validate()?;
            }

            let resources = Resources {
                vcpus: cpus,
                memory_mib,
                writable_mib,
                gpus,
            };
            let creation: Creation = match (prepared, image, template) {
                (Some(path), None, None) => {
                    if entrypoint.is_some() {
                        return Err(io::Error::other(
                            "--entrypoint applies to OCI image sources",
                        ));
                    }

                    let (image, prepared) = client.import(&path).await?;
                    let mut process = prepared.process;
                    if readiness.is_some() {
                        process.readiness = readiness;
                    }

                    if let Some(path) = working_directory {
                        process.working_directory = path;
                    }

                    if let Some(user) = user {
                        process.user = user;
                    }

                    if let Some(signal) = stop_signal {
                        process.stop_signal = signal;
                    }

                    process.validate()?;
                    let mut env = prepared.env;
                    env.retain(|name, _| !secret_environment.contains_key(name));
                    env.extend(environment);
                    let spec = InstanceSpec {
                        workspaces: resolve_workspaces(&client, &workspaces).await?,
                        private_network: private_network.clone(),
                        secret_environment,
                        ledgers: ledgers.clone(),
                        children: None,
                        restart,
                        auto_remove,
                        mounts: resolve_mounts(&client, &mounts).await?,
                        egress,
                        published_ports,
                        name,
                        image,
                        argv: if argv.is_empty() { prepared.argv } else { argv },
                        environment: env,
                        process,
                        resources,
                        runtime,
                        isolation,
                    };
                    client
                        .post(
                            "/v1/instances",
                            &CreateRequest {
                                request_id,
                                spec,
                                worker,
                            },
                        )
                        .await?
                }
                (None, image, template) if image.is_some() || template.is_some() => {
                    let source = match (image, template) {
                        (Some(image), None) => Source::Image(image),
                        (None, Some(template)) => Source::Template(template),
                        _ => {
                            return Err(io::Error::other(
                                "select either an image or a filesystem template",
                            ));
                        }
                    };
                    let run = RunSpec {
                        name,
                        auto_remove,
                        launch: Launch {
                            pull_policy,
                            entrypoint,
                            argv,
                            environment,
                            secret_environment,
                            working_directory,
                            user,
                            stop_signal,
                            readiness,
                            restart,
                            workspaces,
                            mounts,
                            published_ports,
                            private_network,
                            egress,
                            ledgers,
                            children: None,
                            resources,
                            runtime,
                            isolation,
                            source,
                        },
                    };
                    let response: cell::runs::RunResponse = client
                        .post(
                            "/v1/runs",
                            &RunRequest {
                                request_id,
                                run,
                                worker,
                            },
                        )
                        .await?;
                    wait_run(&client, request_id, response).await?
                }
                _ => {
                    return Err(io::Error::other(
                        "select exactly one image or --prepared source",
                    ));
                }
            };
            eprintln!(
                "instance {} attempt {} operation {}",
                creation.instance.id, creation.instance.attempt, creation.operation.id
            );
            let attempt = creation
                .operation
                .attempt
                .or(Some(creation.instance.attempt));
            wait_operation(&client, creation.operation).await?;
            if detach {
                writeln!(output::stdout(), "{}", creation.instance.spec.name)?;
            } else {
                if matches!(creation.instance.observed, ObservedState::Removed)
                    && creation.instance.completion.is_none()
                {
                    return Err(io::Error::other(
                        "instance was removed; retained logs and application outcome are unavailable",
                    ));
                }

                let outcome = follow_instance(
                    &client,
                    &creation.instance.id.to_string(),
                    0,
                    false,
                    true,
                    attempt,
                )
                .await?;
                if auto_remove {
                    wait_auto_removed(&client, creation.instance.id).await?;
                }
                return Ok(outcome);
            }
        }
        Commands::Ps { json } => {
            let instances: Vec<Instance> = client.get("/v1/instances").await?;
            if json {
                print_json(&instances)?;
            } else {
                writeln!(
                    output::stdout(),
                    "NAME\tSTATE\tRUNTIME\tPORTS\tINSTANCE\tATTEMPT"
                )?;
                for instance in instances {
                    let ports = if matches!(instance.observed, ObservedState::Running { .. }) {
                        instance
                            .spec
                            .published_ports
                            .iter()
                            .map(|port| {
                                format!(
                                    "{}:{}->{}/tcp",
                                    port.bind_address, port.host_port, port.guest_port
                                )
                            })
                            .collect::<Vec<_>>()
                            .join(",")
                    } else {
                        String::new()
                    };
                    writeln!(
                        output::stdout(),
                        "{}\t{}\t{}\t{}\t{}\t{}",
                        instance.spec.name,
                        state_name(&instance.observed),
                        match instance.spec.isolation {
                            Isolation::Standard => instance.spec.runtime.to_string(),
                            isolation => format!("{}+{isolation}", instance.spec.runtime),
                        },
                        ports,
                        instance.id,
                        instance.attempt
                    )?;
                }
            }
        }
        Commands::Cancel { request } => {
            let intent: cell::runs::RunIntent = client
                .post(
                    &format!("/v1/runs/{request}/cancel"),
                    &serde_json::json!({}),
                )
                .await?;
            if intent.state != RunState::Cancelled {
                return Err(io::Error::other("run request was not cancelled"));
            }

            writeln!(output::stdout(), "{request}")?;
        }
        Commands::Inspect {
            target,
            request,
            attempt,
        } => {
            if request {
                let id = target.parse::<RequestId>().map_err(io::Error::other)?;
                let result: cell::runs::RunResponse = client.get(&format!("/v1/runs/{id}")).await?;
                print_json(&result)?;
            } else if let Some(attempt) = attempt {
                let record: Attempt = client
                    .get(&format!("{}/attempts/{attempt}", instance_path(&target)?))
                    .await?;
                print_json(&record)?;
            } else {
                let instance: Instance = client.get(&instance_path(&target)?).await?;
                print_json(&instance)?;
            }
        }
        Commands::Attempts { target, json } => {
            let history: Vec<Attempt> = client
                .get(&format!("{}/attempts", instance_path(&target)?))
                .await?;
            if json {
                print_json(&history)?;
            } else {
                writeln!(output::stdout(), "ATTEMPT\tSTATE\tOUTCOME")?;
                for attempt in history {
                    let outcome = match &attempt.observed {
                        ObservedState::Stopped {
                            outcome: Some(outcome),
                        } => format!("{outcome:?}"),
                        ObservedState::Failed { stage, reason, .. } => {
                            startup_failure(*stage, reason)
                        }
                        ObservedState::Unknown { reason } => {
                            format!("execution outcome unknown: {reason}")
                        }
                        _ => String::new(),
                    };
                    writeln!(
                        output::stdout(),
                        "{}\t{}\t{}",
                        attempt.id,
                        state_name(&attempt.observed),
                        outcome
                    )?;
                }
            }
        }
        Commands::Start {
            target,
            attach,
            request_id,
            json,
        } => {
            let request_id = request_id.unwrap_or_else(RequestId::new);
            eprintln!("start request {request_id}");
            let operation: Operation = client
                .post(
                    &format!("{}/start", instance_path(&target)?),
                    &InstanceRequest {
                        request_id,
                        expected_attempt: None,
                    },
                )
                .await?;
            let operation = wait_operation(&client, operation).await?;
            if attach {
                return follow_instance(
                    &client,
                    &operation.instance.to_string(),
                    0,
                    false,
                    true,
                    operation.attempt,
                )
                .await;
            }
            if json {
                print_json(&operation)?;
            } else {
                let instance: Instance = client
                    .get(&instance_path(&operation.instance.to_string())?)
                    .await?;
                writeln!(output::stdout(), "{}", instance.spec.name)?;
            }
        }
        Commands::Logs {
            target,
            attempt,
            follow,
            offset,
            serial,
        } => {
            let path = instance_path(&target)?;
            if follow {
                return follow_instance(&client, &target, offset, serial, false, attempt).await;
            }

            let instance: Instance = client.get(&path).await?;
            let path = instance_path(&instance.id.to_string())?;
            let attempt = Some(attempt.unwrap_or(instance.attempt));
            let mut offset = offset;
            let mut read = 0;
            while read < cell_protocol::LOG_RETENTION_BYTES {
                let (next, count) = print_logs(&client, &path, offset, serial, attempt).await?;
                if count == 0 {
                    break;
                }

                offset = next;
                read += count;
            }
        }
        Commands::Exec {
            target,
            attempt,
            interactive,
            tty,
            output_offset,
            working_directory,
            user,
            environment,
            request_id,
            argv,
        } => {
            let path = instance_path(&target)?;
            let request_id = request_id.unwrap_or_else(RequestId::new);
            let selected: Instance = client.get(&path).await?;
            let path = instance_path(&selected.id.to_string())?;
            let selected_attempt = attempt.unwrap_or(selected.attempt);
            let expected_attempt = Some(selected_attempt);
            let attempt_query = format!("&attempt={selected_attempt}");
            let status_path = format!("{path}/exec/{request_id}?attempt={selected_attempt}");
            let mut overrides = cell_protocol::ExecOverrides {
                user,
                working_directory,
                environment: Default::default(),
            };
            overrides.validate()?;
            overrides.environment = parse_environment(environment)?;
            eprintln!("exec request {request_id} attempt {selected_attempt}");
            if interactive || tty {
                let terminal = terminal::Terminal::prepare(interactive, tty)?;
                let result: GuestResult = client
                    .post(
                        &format!("{path}/exec-sessions"),
                        &api::ExecSessionRequest {
                            expected_attempt,
                            request_id,
                            argv,
                            overrides,
                            options: cell_protocol::session::Options {
                                stdin: interactive,
                                tty,
                            },
                            initial_size: terminal.size()?,
                        },
                    )
                    .await?;
                match result {
                    GuestResult::ExecSession { version } if version == cell_protocol::VERSION => {}
                    GuestResult::Error { message } => return Err(io::Error::other(message)),
                    _ => {
                        return Err(io::Error::other(
                            "unsupported streaming exec response; command was not rerun",
                        ));
                    }
                }

                let stream = client
                    .attach_exec(&format!(
                        "{path}/exec-sessions/{request_id}/attach?offset={output_offset}{attempt_query}"
                    ))
                    .await?;
                return terminal.run(stream, output_offset).await.map(exit_code);
            }

            if output_offset != 0 {
                return Err(io::Error::other("--output-offset requires -i or -t"));
            }

            let mut result: GuestResult = client
                .post(
                    &format!("{path}/exec"),
                    &ExecRequest {
                        expected_attempt,
                        request_id,
                        argv,
                        overrides,
                    },
                )
                .await?;
            loop {
                match result {
                    GuestResult::Exec {
                        state: ExecState::Running,
                    } => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        result = client.get(&status_path).await?;
                    }
                    GuestResult::Exec {
                        state:
                            ExecState::Exited {
                                outcome,
                                stdout,
                                stderr,
                                truncated,
                            },
                    } => {
                        output::stdout().write_all(&stdout)?;
                        io::stderr().write_all(&stderr)?;
                        if truncated {
                            eprintln!("exec output exceeded retained history and was truncated");
                        }
                        return Ok(exit_code(outcome));
                    }
                    GuestResult::Exec {
                        state: ExecState::Unknown,
                    } => {
                        return Err(io::Error::other(format!(
                            "exec {request_id} outcome is unknown; it was not rerun"
                        )));
                    }
                    GuestResult::Error { message } => return Err(io::Error::other(message)),
                    _ => return Err(io::Error::other("unexpected exec response")),
                }
            }
        }
        Commands::Cp {
            source,
            destination,
            attempt,
            request_id,
            json,
        } => {
            copy::run(
                &client,
                source,
                destination,
                request_id.unwrap_or_else(RequestId::new),
                attempt,
                json,
            )
            .await?;
        }
        Commands::Stop { target, request_id } => {
            mutate(
                &client,
                &target,
                "stop",
                request_id.unwrap_or_else(RequestId::new),
                None,
            )
            .await?
        }
        Commands::Rm { target, request_id } => {
            mutate(
                &client,
                &target,
                "remove",
                request_id.unwrap_or_else(RequestId::new),
                None,
            )
            .await?
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid command group",
            ));
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn wait_auto_removed(
    client: &Client,
    instance: cell::domain::InstanceId,
) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let current: Instance = client.get(&instance_path(&instance.to_string())?).await?;
        if matches!(current.observed, ObservedState::Removed) {
            return Ok(());
        }

        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "application ended but automatic cleanup remains pending; inspect instance {instance}"
                ),
            ));
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(crate) async fn resolve_mounts(
    client: &Client,
    mounts: &[cell::domain::VolumeMountRequest],
) -> io::Result<Vec<cell::domain::VolumeMount>> {
    let mut selected = Vec::new();
    for mount in mounts {
        let inspection: cell::volume::Inspection = client.get(&volume_path(&mount.volume)?).await?;
        selected.push(cell::domain::VolumeMount {
            volume: inspection.volume.id,
            target: mount.target.clone(),
            read_only: mount.read_only,
        });
    }
    Ok(selected)
}

async fn resolve_workspaces(
    client: &Client,
    mounts: &[cell::domain::WorkspaceMountRequest],
) -> io::Result<Vec<cell::domain::WorkspaceMount>> {
    let mut selected = Vec::new();
    for mount in mounts {
        cell::domain::SELECTOR.validate(&mount.workspace)?;
        let inspection: cell::workspace::Inspection = client
            .get(&format!("/v1/workspaces/{}", mount.workspace))
            .await?;
        selected.push(cell::domain::WorkspaceMount {
            workspace: inspection.workspace.id,
            target: mount.target.clone(),
            access: mount.access,
        });
    }
    Ok(selected)
}

pub(crate) fn instance_path(target: &str) -> io::Result<String> {
    cell::domain::SELECTOR.validate(target)?;
    Ok(format!("/v1/instances/{target}"))
}

pub(crate) async fn mutate(
    client: &Client,
    target: &str,
    action: &str,
    request_id: RequestId,
    expected_attempt: Option<AttemptId>,
) -> io::Result<()> {
    let operation: Operation = client
        .post(
            &format!("{}/{action}", instance_path(target)?),
            &InstanceRequest {
                request_id,
                expected_attempt,
            },
        )
        .await?;
    wait_operation(client, operation).await.map(|_| ())
}

pub(crate) async fn wait_operation(
    client: &Client,
    mut operation: Operation,
) -> io::Result<Operation> {
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut previous = None;
    loop {
        if matches!(
            operation.action,
            OperationKind::Create | OperationKind::Start
        ) && matches!(operation.state, OperationState::Pending)
        {
            let instance: Instance = client
                .get(&instance_path(&operation.instance.to_string())?)
                .await?;
            if let ObservedState::Unknown { reason } = &instance.observed {
                let action = if operation.action == OperationKind::Start {
                    "start"
                } else {
                    "creation"
                };
                return Err(io::Error::other(format!(
                    "{action} outcome is unknown: {reason}; inspect instance {} before retrying the original request",
                    operation.instance
                )));
            }

            report_pending(&instance, &mut previous);
        }

        match operation.state {
            OperationState::Complete => {
                if operation.action == OperationKind::Create {
                    eprintln!("instance {}: creation complete", operation.instance);
                }
                return Ok(operation);
            }
            OperationState::Failed { ref reason, code } => {
                if matches!(
                    operation.action,
                    OperationKind::Create | OperationKind::Start
                ) {
                    if let Some(attempt) = operation.attempt
                        && let Ok(record) = client
                            .get::<Attempt>(&format!(
                                "/v1/instances/{}/attempts/{attempt}",
                                operation.instance
                            ))
                            .await
                        && let ObservedState::Failed {
                            stage,
                            reason,
                            code: observed_code,
                        } = record.observed
                    {
                        return Err(startup_error(stage, &reason, observed_code.or(code)));
                    }
                    return Err(Error::new(
                        code.unwrap_or(Category::Internal),
                        format!("instance launch failed: {reason}"),
                    )
                    .into());
                }
                return Err(Error::new(code.unwrap_or(Category::Internal), reason.clone()).into());
            }
            OperationState::Pending => {}
        }

        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "operation {} remains pending; inspect the instance before retrying",
                    operation.id
                ),
            ));
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
        operation = client
            .get(&format!("/v1/operations/{}", operation.id))
            .await?;
    }
}

pub(crate) async fn print_logs(
    client: &Client,
    path: &str,
    offset: u64,
    serial: bool,
    attempt: Option<AttemptId>,
) -> io::Result<(u64, usize)> {
    let selected = attempt
        .map(|attempt| format!("&attempt={attempt}"))
        .unwrap_or_default();
    let result: GuestResult = client
        .get(&format!(
            "{path}/logs?offset={offset}&serial={serial}{selected}"
        ))
        .await?;
    if let GuestResult::Logs {
        next_offset,
        truncated,
        bytes,
        ..
    } = result
    {
        if truncated {
            eprintln!("log history was truncated before the requested offset");
        }

        output::stdout().write_all(&bytes)?;
        output::stdout().flush()?;
        Ok((next_offset, bytes.len()))
    } else {
        Err(io::Error::other("unexpected log response"))
    }
}

pub(crate) async fn follow_instance(
    client: &Client,
    target: &str,
    mut offset: u64,
    serial: bool,
    stop_on_interrupt: bool,
    selected: Option<AttemptId>,
) -> io::Result<ExitCode> {
    let instance: Instance = client.get(&instance_path(target)?).await?;
    let path = instance_path(&instance.id.to_string())?;
    let attempt = selected.unwrap_or(instance.attempt);
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    loop {
        offset = print_logs(client, &path, offset, serial, Some(attempt))
            .await?
            .0;
        let record: Attempt = client.get(&format!("{path}/attempts/{attempt}")).await?;
        match record.observed {
            ObservedState::Stopped { outcome } => {
                loop {
                    let (next, count) =
                        print_logs(client, &path, offset, serial, Some(attempt)).await?;
                    if next == offset || count == 0 {
                        break;
                    }

                    offset = next;
                }
                return Ok(outcome.map(exit_code).unwrap_or(ExitCode::from(125)));
            }
            ObservedState::Failed {
                stage,
                reason,
                code,
            } => {
                return Err(startup_error(stage, &reason, code));
            }
            ObservedState::Unknown { reason } => {
                return Err(io::Error::other(format!(
                    "execution outcome unknown: {reason}"
                )));
            }
            ObservedState::Removed => {
                return Err(io::Error::other(
                    "instance was removed; retained logs and application outcome are unavailable",
                ));
            }
            _ => {}
        }
        tokio::select! {
            _=tokio::time::sleep(Duration::from_millis(100))=>{},
            _=interrupt.recv()=>{if stop_on_interrupt {mutate(client,&instance.id.to_string(),"stop",RequestId::new(),Some(attempt)).await?;}else{return Ok(ExitCode::SUCCESS);}}
        }
    }
}

pub(crate) fn report_pending(instance: &Instance, previous: &mut Option<String>) {
    if matches!(instance.observed, ObservedState::Pending { .. }) {
        let message = format!(
            "instance {} attempt {} operation {}: {}",
            instance.id, instance.attempt, instance.operation, instance.observed
        );
        if previous.as_ref() != Some(&message) {
            eprintln!("{message}");
            *previous = Some(message);
        }
    }
}

pub(crate) fn startup_failure(stage: StartupStage, reason: &str) -> String {
    match stage {
        StartupStage::Application => format!("application launch failed: {reason}"),
        StartupStage::Boot => format!("guest boot failed: {reason}"),
        _ => format!("instance launch failed at {stage}: {reason}"),
    }
}

fn startup_error(stage: StartupStage, reason: &str, code: Option<Category>) -> io::Error {
    Error::new(
        code.unwrap_or(Category::Internal),
        startup_failure(stage, reason),
    )
    .into()
}

pub(crate) fn exit_code(outcome: ExitOutcome) -> ExitCode {
    match outcome {
        ExitOutcome::Code(code) => ExitCode::from(code.clamp(0, 255) as u8),
        ExitOutcome::Signal(signal) => ExitCode::from((128 + signal).clamp(0, 255) as u8),
    }
}

pub(crate) fn state_name(state: &ObservedState) -> &'static str {
    match state {
        ObservedState::Pending { .. } => "starting",
        ObservedState::Running {
            application_ready: true,
            ..
        } => "ready",
        ObservedState::Running { .. } => "running",
        ObservedState::Stopped { .. } => "stopped",
        ObservedState::Failed { .. } => "failed",
        ObservedState::Unknown { .. } => "unknown",
        ObservedState::Deleting => "deleting",
        ObservedState::Removed => "removed",
    }
}
