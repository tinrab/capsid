use std::os::unix::net::UnixListener;

use capsid_core::testing::Result;
use rmcp::{ServiceExt as _, model::CallToolRequestParams, transport::TokioChildProcess};
use serde_json::{Map, Value, json};
use tokio::process::Command;

const TOOLS: [&str; 20] = [
    "checkpoint_create",
    "checkpoint_fork",
    "checkpoint_list",
    "checkpoint_remove",
    "checkpoint_restore",
    "fs_chmod",
    "fs_list",
    "fs_mkdir",
    "fs_read",
    "fs_remove",
    "fs_rename",
    "fs_stat",
    "fs_write",
    "sandbox_exec",
    "sandbox_fork",
    "sandbox_inspect",
    "sandbox_list",
    "sandbox_remove",
    "sandbox_run",
    "sandbox_stop",
];

fn arguments(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        other => panic!("tool arguments are an object, not {other}"),
    }
}

// Only calls that fail before they reach the daemon are made, so the socket
// never has to answer.
#[tokio::test]
async fn test_capsid_mcp_lists_its_tools_and_answers_failures_as_their_body() -> Result {
    let root = tempfile::tempdir()?;
    let socket = root.path().join("api.sock");
    let _listener = UnixListener::bind(&socket)?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_capsid"));
    command.arg("--socket").arg(&socket).arg("mcp");
    let client = ().serve(TokioChildProcess::new(command)?).await?;

    let server = client
        .peer_info()
        .and_then(|info| info.server_info.as_ref().map(|server| server.name.clone()));
    assert_eq!(server.as_deref(), Some("capsid"));
    let tools = client.list_tools(Option::default()).await?.tools;
    let mut names: Vec<&str> = tools.iter().map(|tool| tool.name.as_ref()).collect();
    names.sort_unstable();
    assert_eq!(names, TOOLS);
    for tool in &tools {
        assert!(
            tool.description
                .as_ref()
                .is_some_and(|text| text.len() > 30),
            "{} says what it does",
            tool.name
        );
    }
    let exec = tools
        .iter()
        .find(|tool| tool.name == "sandbox_exec")
        .map(|tool| Value::Object(tool.input_schema.as_ref().clone()));
    let required = exec.as_ref().map(|schema| &schema["required"]);
    assert_eq!(required, Some(&json!(["sandbox", "command"])));

    let call = CallToolRequestParams::new("sandbox_exec").with_arguments(arguments(json!({
        "sandbox": "box",
        "command": ["true"],
        "timeout_seconds": 0,
    })));
    let result = client.call_tool(call).await?;
    assert_eq!(result.is_error, Some(true));
    let Some(text) = result.content.first().and_then(|content| content.as_text()) else {
        panic!("a failure is one text block");
    };
    let body: Value = serde_json::from_str(&text.text)?;
    assert_eq!(body["failure"], "invalid_input");

    client.cancel().await?;
    Ok(())
}
