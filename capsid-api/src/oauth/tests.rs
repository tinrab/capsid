use super::challenge;

#[test]
fn test_the_challenge_names_the_metadata_of_the_path_at_an_https_origin() {
    let value = |origin, path| {
        challenge(origin, path).map(|value| value.to_str().unwrap_or_default().to_owned())
    };
    assert_eq!(
        value(Some("https://capsid.example"), "/v1/mcp/web").as_deref(),
        Some(
            "Bearer resource_metadata=\"https://capsid.example/.well-known/oauth-protected-resource/v1/mcp/web\""
        )
    );
    assert_eq!(
        value(Some("https://capsid.example"), "/").as_deref(),
        Some(
            "Bearer resource_metadata=\"https://capsid.example/.well-known/oauth-protected-resource\""
        )
    );
    assert_eq!(value(Some("http://capsid.example"), "/v1/mcp"), None);
    assert_eq!(value(None, "/v1/mcp"), None);
}
