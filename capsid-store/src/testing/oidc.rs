use capsid_core::testing::Result;
use capsid_model::{
    Name, OidcId, ProjectId, SessionId,
    access::Principal,
    oidc::{DEFAULT_SESSION_TTL_MS, Provider, Session},
    time::UnixMillis,
};

// A provider named okta of `project`, or of the cluster, that reads groups.
pub fn provider(project: Option<ProjectId>) -> Result<Provider> {
    Ok(Provider {
        id: OidcId::new(),
        name: Name::create("okta")?,
        project,
        project_name: None,
        issuer: "https://acme.okta.example".to_owned(),
        client_id: "0oa1".to_owned(),
        has_secret: true,
        scopes: Vec::new(),
        name_claim: "email".to_owned(),
        groups_claim: Some("groups".to_owned()),
        domains: Vec::new(),
        roots: None,
        session_ttl_ms: DEFAULT_SESSION_TTL_MS,
        browser: false,
        created_at: UnixMillis::from_ms(0),
        created_by: Principal::Root,
    })
}

// Alice's session through `provider`, opened at `at` for the default lifetime.
pub fn session(provider: OidcId, project: ProjectId, at: UnixMillis) -> Session {
    Session {
        id: SessionId::new(),
        provider,
        provider_name: "okta".to_owned(),
        project: Some(project),
        person: "alice@acme.example".to_owned(),
        groups: Vec::new(),
        created_at: at,
        expires_at: at.after(DEFAULT_SESSION_TTL_MS),
        revoked_at: None,
        peer: None,
        grant: None,
        access_expires_at: None,
    }
}
