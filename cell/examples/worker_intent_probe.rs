//! Local fixture for the accepted-intent runtime tests. This is not a network
//! command endpoint and deliberately requires the state owner's filesystem access.

use std::{
    io::{self, Read},
    path::PathBuf,
};

use cell::{
    domain::{AttemptId, InstanceId, InstanceSpec, ObservedState, OperationKind, RequestId},
    execution::Delivery,
    store::{ControllerStore, WorkerJournal},
};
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
    action: cell_protocol::GuestAction,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [root, action] = args.as_slice() else {
        return Err("use ROOT version|source|step|apply|observations|ack|guest".into());
    };
    let root = PathBuf::from(root);
    let mut input = Vec::new();
    io::stdin()
        .take((cell::execution::MAX_COMMAND_BYTES + 4096) as u64)
        .read_to_end(&mut input)?;
    let response = match action.as_str() {
        "version" => serde_json::json!({"cluster_protocol_version":cell::versions::CLUSTER}),
        "source" | "step" => {
            std::fs::create_dir_all(&root)?;
            let mut source = ControllerStore::open(&root.join("controller.db"))?;
            let instance = if action == "source" {
                let request: Source = serde_json::from_slice(&input)?;
                source.create(request.request_id, request.spec)?.instance
            } else {
                let request: Step = serde_json::from_slice(&input)?;
                if let Some(observed) = request.observed {
                    let current = source.get(&request.instance.to_string())?;
                    source.observe(current.id, current.attempt, observed)?;
                }
                source.request(request.instance, request.request_id, request.action)?;
                source.get(&request.instance.to_string())?
            };
            serde_json::json!({"attempts": source.attempts(&instance.id.to_string())?, "instance":instance})
        }
        "apply" => {
            let delivery: Delivery = serde_json::from_slice(&input)?;
            serde_json::to_value(
                WorkerJournal::open(&root.join("worker.db"))?.accept_execution(&delivery)?,
            )?
        }
        "observations" => serde_json::to_value(
            WorkerJournal::open(&root.join("worker.db"))?.execution_observations()?,
        )?,
        "ack" => {
            let request: Ack = serde_json::from_slice(&input)?;
            serde_json::to_value(
                WorkerJournal::open(&root.join("worker.db"))?.acknowledge_execution(
                    request.instance,
                    request.attempt,
                    request.sequence,
                )?,
            )?
        }
        "guest" => {
            let request: Guest = serde_json::from_slice(&input)?;
            let config: cell::supervisor::SupervisorConfig = cell::host::read_json(
                &root
                    .join("attempts")
                    .join(request.attempt.to_string())
                    .join("supervisor.json"),
            )?;
            if config.attempt != request.attempt {
                return Err("guest attempt mismatch".into());
            }
            serde_json::to_value(cell::host::guest_request(
                &cell::supervisor::vm_root(&root, &config).join("vsock.sock"),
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
