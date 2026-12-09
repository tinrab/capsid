use std::{
    io::{self, Read},
    path::PathBuf,
};

use capsid_authority::Authority;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, OperationKind, RequestId,
    execution::Delivery,
};
use capsid_runtime::Channel;
use capsid_store::{ControllerStore, NewInstance};
use capsid_worker_journal::WorkerJournal;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    request_id: RequestId,
    spec: InstanceSpec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    request_id: RequestId,
    instance: InstanceId,
    action: OperationKind,
    observed: Option<ObservedState>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ack {
    instance: InstanceId,
    attempt: AttemptId,
    sequence: std::num::NonZeroU64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Guest {
    attempt: AttemptId,
    request: String,
    action: capsid_protocol::GuestAction,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [root, action] = args.as_slice() else {
        return Err("use ROOT version|source|step|apply|observations|ack|guest".into());
    };
    let root = StateRoot::new(PathBuf::from(root));
    let mut input = Vec::new();
    io::stdin()
        .take((capsid_model::execution::MAX_COMMAND_BYTES + 4096) as u64)
        .read_to_end(&mut input)?;
    let response = match action.as_str() {
        "version" => {
            serde_json::json!({"cluster_protocol_version":capsid_model::versions::CLUSTER_PROTOCOL})
        }
        "source" | "step" => {
            std::fs::create_dir_all(&root)?;
            let mut source = ControllerStore::open(&Authority::isolated(&root.controller_db())?)?;
            let instance = if action == "source" {
                let request: Source = serde_json::from_slice(&input)?;
                source
                    .create_instance(NewInstance::new(request.request_id, request.spec))?
                    .instance
            } else {
                let request: Step = serde_json::from_slice(&input)?;
                if let Some(observed) = request.observed {
                    let current = source.find_instance(request.instance)?;
                    source.observe_instance(current.id, current.attempt, observed)?;
                }

                source.request_operation(request.instance, request.request_id, request.action)?;
                source.find_instance(request.instance)?
            };
            serde_json::json!({"attempts": source.list_attempts(instance.id)?, "instance":instance})
        }
        "apply" => {
            let delivery: Delivery = serde_json::from_slice(&input)?;
            serde_json::to_value(
                WorkerJournal::open(&root.worker_db())?.accept_execution(&delivery)?,
            )?
        }
        "observations" => serde_json::to_value(
            WorkerJournal::open(&root.worker_db())?.list_execution_observations()?,
        )?,
        "ack" => {
            let request: Ack = serde_json::from_slice(&input)?;
            serde_json::to_value(
                WorkerJournal::open(&root.worker_db())?.acknowledge_execution(
                    request.instance,
                    request.attempt,
                    request.sequence,
                )?,
            )?
        }
        "guest" => {
            let request: Guest = serde_json::from_slice(&input)?;
            let config: capsid_attempt::SupervisorConfig =
                capsid_host::read_json(&root.attempt(request.attempt).supervisor())?;
            if config.attempt != request.attempt {
                return Err("guest attempt mismatch".into());
            }
            serde_json::to_value(Channel::of(&root, &config.launch()).request(
                request.attempt,
                &request.request,
                request.action,
            )?)?
        }
        _ => return Err("unknown fixture action".into()),
    };
    println!("{}", serde_json::to_string(&response)?);
    Ok(())
}
