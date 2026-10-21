//! CLI private network catalogue and explicit attachment selection.
use super::*;
use crate::args::NetworkCommands;

pub(super) async fn run(command: Commands, client: Client) -> io::Result<ExitCode> {
    let Commands::Network { command } = command else {
        return Err(io::Error::other("expected network command"));
    };
    match command {
        NetworkCommands::Create {
            name,
            services,
            request_id,
        } => {
            let request = cell::private_network::CreateRequest {
                request_id: request_id.unwrap_or_default(),
                spec: cell::private_network::NetworkSpec { name, services },
            };
            request.spec.validate()?;
            let network: cell::private_network::Network =
                client.post("/v1/networks", &request).await?;
            print_json(&network)?;
        }
        NetworkCommands::Ls => {
            let networks: Vec<cell::private_network::Network> = client.get("/v1/networks").await?;
            print_json(&networks)?;
        }
        NetworkCommands::Inspect { target } => {
            let network: cell::private_network::Inspection =
                client.get(&format!("/v1/networks/{target}/status")).await?;
            print_json(&network)?;
        }
        NetworkCommands::Rm { target, request_id } => {
            let network: cell::private_network::Network = client
                .post(
                    &format!("/v1/networks/{target}/remove"),
                    &cell::private_network::RemoveRequest {
                        request_id: request_id.unwrap_or_default(),
                    },
                )
                .await?;
            print_json(&network)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
pub(super) async fn attachment(
    client: &Client,
    target: Option<String>,
    provide: Vec<cell::private_network::ServicePort>,
    allow: Vec<cell::private_network::ServicePort>,
) -> io::Result<Option<cell::private_network::Attachment>> {
    let Some(target) = target else {
        return Ok(None);
    };
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("private_network_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(cell::private_network::VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support private networking",
        ));
    }
    let network: cell::private_network::Network =
        client.get(&format!("/v1/networks/{target}")).await?;
    let attachment = cell::private_network::Attachment {
        network: network.id,
        provide,
        allow,
    };
    network.validate_attachment(&attachment)?;
    Ok(Some(attachment))
}
