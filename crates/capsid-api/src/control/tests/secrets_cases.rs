use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(&[route::SECRETS], dispatch(secrets::List, &mut world.core))?;
    cases.hidden(
        &[route::SECRET],
        dispatch(
            secrets::Get {
                name: "token".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::SECRET_REMOVE],
        dispatch(
            secrets::Remove {
                name: "token".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::SECRET_SHARE],
        dispatch(
            secrets::Share {
                name: "token".into(),
                request: SecretShareRequest { shared: true },
            },
            &mut world.core,
        ),
    );
    cases.empty(
        &[route::KMS_KEYS],
        dispatch(kms_keys::List, &mut world.core),
    )?;
    cases.empty(
        &[route::AUTHORITIES],
        dispatch(authorities::List, &mut world.core),
    )?;
    cases.empty(
        &[route::OIDC_PROVIDERS],
        dispatch(oidc_providers::List, &mut world.core),
    )?;
    let okta = || "okta".to_owned();
    cases.hidden(
        &[route::OIDC_PROVIDER],
        dispatch(oidc_providers::Get { target: okta() }, &mut world.core),
    );
    cases.hidden(
        &[route::OIDC_PROVIDER],
        dispatch(
            oidc_providers::Update {
                target: okta(),
                update: ProviderUpdate::default(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::OIDC_PROVIDER_REMOVE],
        dispatch(oidc_providers::Remove { target: okta() }, &mut world.core),
    );
    let internal = || "internal".to_owned();
    cases.hidden(
        &[route::AUTHORITY],
        dispatch(authorities::Get { target: internal() }, &mut world.core),
    );
    cases.hidden(
        &[route::AUTHORITY],
        dispatch(
            authorities::Update {
                target: internal(),
                update: ca::AuthorityUpdate::default(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::AUTHORITY_ROTATE],
        dispatch(
            authorities::Rotate {
                target: internal(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::AUTHORITY_BUNDLE],
        dispatch(
            authorities::ReadBundle { target: internal() },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::AUTHORITY_ISSUE],
        dispatch(
            authorities::Issue {
                target: internal(),
                request: IssueRequest {
                    names: vec!["api.internal.acme.example".to_owned()],
                    ..IssueRequest::default()
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::AUTHORITY_SIGN],
        dispatch(
            authorities::Sign {
                target: internal(),
                request: ca::SignRequest::default(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::AUTHORITY_REMOVE],
        dispatch(authorities::Remove { target: internal() }, &mut world.core),
    );
    let orders = || "orders".to_owned();
    cases.hidden(
        &[route::KMS_KEY],
        dispatch(kms_keys::Get { target: orders() }, &mut world.core),
    );
    cases.hidden(
        &[route::KMS_KEY_ROTATE],
        dispatch(
            kms_keys::Rotate {
                target: orders(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::KMS_KEY],
        dispatch(
            kms_keys::Update {
                target: orders(),
                update: kms::KeyUpdate {
                    rotate_every_ms: None,
                    manual_rotation: true,
                    min_decrypt_version: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::KMS_KEY_USE],
        dispatch(
            kms_keys::Use {
                target: orders(),
                operation: kms::Operation::DataKey {
                    context: Vec::new(),
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::KMS_KEY_REMOVE],
        dispatch(kms_keys::Remove { target: orders() }, &mut world.core),
    );
    cases.empty(&[route::ISSUERS], dispatch(issuers::List, &mut world.core))?;
    cases.empty(&[route::HOOKS], dispatch(hooks::List, &mut world.core))?;
    // A kind is seen only along its project's path.
    cases.empty(&[route::KINDS], dispatch(kinds::List, &mut world.core))?;
    let postgres = || "postgres".to_owned();
    cases.hidden(
        &[route::KIND],
        dispatch(kinds::Get { name: postgres() }, &mut world.core),
    );
    cases.hidden(
        &[route::KIND_REMOVE],
        dispatch(kinds::Remove { name: postgres() }, &mut world.core),
    );
    cases.hidden(
        &[route::KIND_OBJECTS],
        dispatch(kinds::ListObjects { kind: postgres() }, &mut world.core),
    );
    cases.hidden(
        &[route::KIND_OBJECT],
        dispatch(
            kinds::GetObject {
                kind: postgres(),
                name: "main".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::KIND_OBJECT_REMOVE],
        dispatch(
            kinds::RemoveObject {
                caller: world.caller.clone(),
                kind: postgres(),
                name: "main".into(),
                request: kind::RemoveObjectRequest { force: false },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::HOOK_REMOVE],
        dispatch(
            hooks::Remove {
                name: "policy".into(),
            },
            &mut world.core,
        ),
    );
    // Setting a hook of that name makes one in the caller's own project.
    let own = dispatch(
        hooks::Put {
            name: "policy".parse()?,
            request: PutHookRequest {
                spec: HookSpec {
                    target: HookTarget::Script {
                        script: "policy".parse()?,
                    },
                    operations: [HookOperation::Run].into(),
                    mode: HookMode::Validate,
                    timeout_ms: 1_000,
                    failure: HookFailure::Deny,
                },
            },
        },
        &mut world.core,
    )?;
    assert_ne!(own.project, world.a.id);
    cases.covered.insert(route::HOOK);
    dispatch(
        hooks::Remove {
            name: "policy".into(),
        },
        &mut world.core,
    )?;
    cases.hidden(
        &[route::ISSUER],
        dispatch(
            issuers::Get {
                name: valid_name("orders"),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::ISSUER_REMOVE],
        dispatch(
            issuers::Remove {
                name: valid_name("orders"),
            },
            &mut world.core,
        ),
    );
    cases.empty(
        &[route::REGISTRY_LOGINS],
        dispatch(registry_logins::List, &mut world.core),
    )?;
    let scope = world.core.store.scope();
    let sink = |host: &str| Sink {
        url: format!("https://{host}/v1/logs"),
        headers: Default::default(),
    };
    world.core.store.set_scope(Scope::Project(world.a.id));
    let set = log_sinks::Set {
        request: SetSinkRequest {
            sink: Some(sink("a.example")),
        },
    };
    dispatch(set, &mut world.core)?;
    world.core.store.set_scope(scope);
    assert_eq!(
        dispatch(log_sinks::Get, &mut world.core)?,
        SinkStatus::default()
    );
    let set = log_sinks::Set {
        request: SetSinkRequest {
            sink: Some(sink("b.example")),
        },
    };
    dispatch(set, &mut world.core)?;
    world.core.store.set_scope(Scope::Project(world.a.id));
    let kept = dispatch(log_sinks::Get, &mut world.core)?;
    assert_eq!(kept.sink, Some(sink("a.example")));
    world.core.store.set_scope(scope);
    cases.covered.insert(route::LOG_SINK);
    cases.hidden(
        &[route::REGISTRY_LOGOUT],
        dispatch(
            registry_logins::Remove {
                request: RegistryLogoutRequest {
                    registry: "registry.example".into(),
                },
            },
            &mut world.core,
        ),
    );
    cases.empty(&[route::LEDGERS], dispatch(ledgers::List, &mut world.core))?;
    cases.empty(&[route::SCRIPTS], dispatch(scripts::List, &mut world.core))?;
    let hello = || "hello".to_owned();
    cases.hidden(
        &[route::SCRIPT],
        dispatch(scripts::Get { target: hello() }, &mut world.core),
    );
    cases.hidden(
        &[route::SCRIPT_ROLLBACK],
        dispatch(
            scripts::Rollback {
                target: hello(),
                request: script::RollbackRequest {
                    request_id: RequestId::new(),
                    version: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::SCRIPT_REMOVE],
        dispatch(scripts::Remove { target: hello() }, &mut world.core),
    );
    cases.hidden(
        &[route::SCRIPT_PUSHES],
        dispatch(
            scripts::Source {
                target: hello(),
                version: None,
            },
            &mut world.core,
        ),
    );
    let tasks = || world.ledger.id.to_string();
    // The data routes find the ledger before they reach its sequencer.
    cases.hidden(
        &[
            route::LEDGER,
            route::LEDGER_SHARDS,
            route::LEDGER_ENTRIES,
            route::LEDGER_TAIL,
            route::LEDGER_CLAIM,
            route::LEDGER_RELEASE,
            route::LEDGER_TRIM,
            route::LEDGER_SNAPSHOT,
            route::LEDGER_SNAPSHOTS,
            route::LEDGER_FORK,
            route::LEDGER_REOPEN,
        ],
        dispatch(ledgers::Get { target: tasks() }, &mut world.core),
    );
    cases.hidden(
        &[route::LEDGER_SET],
        dispatch(
            ledgers::Set {
                target: tasks(),
                change: serde_json::from_value(json!({"max_mib": 64}))?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::LEDGER_REMOVE],
        dispatch(
            ledgers::Remove {
                target: tasks(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    cases.empty(&[route::FAULTS], dispatch(faults::List, &mut world.core))?;
    // A fault in another project can't name the instance it would reach.
    cases.hidden(
        &[route::FAULTS],
        dispatch(
            faults::Create {
                request: serde_json::from_value(json!({
                    "request_id": RequestId::new(),
                    "spec": {"kind": "pause", "instance": "app", "duration_ms": 1_000},
                }))?,
            },
            &mut world.core,
        ),
    );
    let fault = || world.fault.id.to_string();
    cases.hidden(
        &[route::FAULT],
        dispatch(faults::Get { target: fault() }, &mut world.core),
    );
    cases.hidden(
        &[route::FAULT_REMOVE],
        dispatch(faults::Remove { target: fault() }, &mut world.core),
    );
    cases.empty(
        &[route::EGRESS],
        dispatch(egress::List { after: None }, &mut world.core).map(|page| page.records),
    )?;
    cases.hidden(
        &[route::EGRESS_NAME],
        dispatch(
            egress::Get {
                name: "agent".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::EGRESS_REVISION],
        dispatch(
            egress::Revision {
                reference: world.entry.reference,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::EGRESS_REMOVE],
        dispatch(
            egress::Remove {
                request: EgressRemoveRequest {
                    request_id: RequestId::new(),
                    reference: world.entry.reference,
                },
            },
            &mut world.core,
        ),
    );
    Ok(())
}
