use capsid_client::{Client, Credentials, Result as ClientResult, Server};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    access::{CreateTokenRequest, Created, DEFAULT_TOKEN_TTL_MS, Whoami},
    api::route,
    cluster_file::ClusterFile,
};

use crate::{context, token};

const ROLE: &str = "cluster-admin";

const CLUSTER: &str = "cluster";

// Gives the operator a context named after the cluster, with a token that
// administers it, and makes it the active one. Returns whether it was made or
// changed; a context whose token still works keeps it.
pub(crate) async fn keep_context(file: &ClusterFile, leader: &Client) -> Result<bool> {
    let name = file.name.as_str();
    let kept = context::credentials_of(name)?;
    let bearer = kept.as_ref().and_then(|kept| kept.token.clone());
    let credentials = match bearer {
        Some(bearer) => {
            let wanted = credentials(file, leader, bearer).await?;
            match works(leader, &wanted).await {
                Ok(true) if kept.as_ref() == Some(&wanted) => return Ok(false),
                Ok(true) => wanted,
                Ok(false) => credentials(file, leader, create_token(leader).await?).await?,
                Err(error) => return Err(error),
            }
        }
        None => credentials(file, leader, create_token(leader).await?).await?,
    };
    context::keep(name, &credentials)?;
    Ok(true)
}

async fn create_token(leader: &Client) -> Result<String> {
    let request = CreateTokenRequest {
        request_id: RequestId::new(),
        // The operator may have several machines, and each gets its own.
        name: format!("cluster-up-{:.8}", RequestId::new().to_string()),
        role: ROLE.to_owned(),
        on: Some(CLUSTER.parse()?),
        ttl_ms: DEFAULT_TOKEN_TTL_MS,
    };
    let created: Created = leader.post(route::TOKENS, &request).await?;
    Ok(created.bearer)
}

async fn credentials(file: &ClusterFile, leader: &Client, bearer: String) -> Result<Credentials> {
    if let Some(api) = &file.api {
        return Ok(Credentials::at(
            format!("https://{}", api.host),
            Some(bearer),
            None,
        ));
    }

    let servers: Vec<Server> = token::servers(leader, Vec::new()).await?;
    Ok(Credentials::new(
        token::cluster_ca(leader).await?,
        servers,
        Some(bearer),
        None,
    ))
}

// Whether the cluster still takes a token. It's asked at the controllers, since
// the route to the API may still wait for its DNS record or certificate.
async fn works(leader: &Client, credentials: &Credentials) -> Result<bool> {
    let direct = Credentials::new(
        token::cluster_ca(leader).await?,
        token::servers(leader, Vec::new()).await?,
        credentials.token.clone(),
        None,
    );
    let answer: ClientResult<Whoami> = Client::https(&direct)?.get(route::WHOAMI).await;
    // The operator's machine may not reach the controllers' addresses, which
    // says nothing about the token.
    Ok(answer
        .map_err(Error::from)
        .err()
        .map(|error| error.category())
        != Some(Category::Unauthenticated))
}
