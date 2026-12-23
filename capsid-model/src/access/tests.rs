use super::*;

fn role(name: &str) -> Result<Role> {
    Role::get_built_in(name).ok_or_else(|| Error::invalid(format!("no role {name}")))
}

#[test]
fn test_built_in_roles_grant_in_order() -> Result<()> {
    let read: Action = "instance.read".parse()?;
    let output: Action = "instance.output".parse()?;
    let tokens: Action = "token.write".parse()?;
    let projects: Action = "project.write".parse()?;
    let viewer = role(VIEWER)?;
    let member = role(MEMBER)?;
    let admin = role(ADMIN)?;
    let operator = role(OPERATOR)?;
    assert!(viewer.allows(read) && !viewer.allows(output));
    assert!(member.allows(output) && !member.allows(tokens));
    // Every kind a project holds, egress policies included.
    assert!(member.allows("egress.write".parse()?));
    // An admin writes the projects below its own: a project is written
    // from its parent, so no admin raises its own project's terms.
    assert!(admin.allows(tokens) && admin.allows(projects) && !member.allows(projects));
    assert!(operator.allows(projects) && !operator.allows(read));
    assert!(role(CLUSTER_ADMIN)?.allows("cluster.write".parse()?));
    // Profiles are written where they are owned: an admin sells its own
    // project's profiles to the projects below it.
    let profiles: Action = "profile.write".parse()?;
    let restrict: Action = "restriction.write".parse()?;
    assert!(operator.allows(profiles) && operator.allows("profile.read".parse()?));
    assert!(admin.allows(profiles) && !member.allows("profile.read".parse()?));
    assert!(admin.allows(restrict) && !member.allows(restrict));
    assert!(viewer.allows("restriction.read".parse()?));
    // Whoever writes a sign-in provider decides who signs in as whom, so only a
    // cluster admin writes the cluster's, and an admin those of its project.
    let providers: Action = "oidc.write".parse()?;
    assert!(operator.allows("oidc.read".parse()?) && !operator.allows(providers));
    assert!(admin.allows(providers) && role(CLUSTER_ADMIN)?.allows(providers));
    // A member runs a workload's declared actions; a viewer does not.
    let act: Action = "workload.act".parse()?;
    assert!(member.allows(act) && !viewer.allows(act));
    // A developer reads and creates projects below; it writes nothing.
    let developer = role(DEVELOPER)?;
    let create: Action = "project.act".parse()?;
    assert!(developer.allows(create) && developer.allows(read));
    assert!(!developer.allows(projects) && !developer.allows("instance.write".parse()?));
    assert!(admin.allows(create) && operator.allows(create) && !member.allows(create));
    Ok(())
}

#[test]
fn test_action_patterns_parse_match_and_cover() -> Result<()> {
    let every: ActionPattern = "*".parse()?;
    let instances: ActionPattern = "instance.*".parse()?;
    let reads: ActionPattern = "*.read".parse()?;
    let exact: ActionPattern = "instance.read".parse()?;
    assert!(instances.matches("instance.exec".parse()?));
    assert!(!instances.matches("volume.read".parse()?));
    assert!(reads.matches("volume.read".parse()?));
    assert!(every.covers(instances) && instances.covers(exact) && reads.covers(exact));
    assert!(!exact.covers(instances) && !instances.covers(reads));
    assert_eq!(instances.to_string(), "instance.*");
    assert!("instance".parse::<ActionPattern>().is_err());
    assert!("instance.fly".parse::<ActionPattern>().is_err());
    assert!("instance.*".parse::<Action>().is_err());
    Ok(())
}

#[test]
fn test_subject_targets_name_tokens_scripts_and_ssh_principals() -> Result<()> {
    let ssh: SubjectTarget = "ssh/ops/alice".parse()?;
    assert_eq!(ssh.kind, SubjectKind::Ssh);
    assert_eq!(ssh.name, "ops/alice");
    assert_eq!(ssh.to_string(), "ssh/ops/alice");
    assert_eq!(
        "token/ci".parse::<SubjectTarget>()?.kind,
        SubjectKind::Token
    );
    for invalid in ["ssh/ops", "ssh/ops/", "ssh//alice", "token/", "user/alice"] {
        assert!(invalid.parse::<SubjectTarget>().is_err(), "{invalid}");
    }
    let principal = Principal::Ssh {
        authority: AuthorityId::new(),
        name: "ops".to_owned(),
        principal: "alice".to_owned(),
    };
    assert_eq!(principal.to_string(), "SSH user alice of ops");
    Ok(())
}

#[test]
fn test_object_targets_name_grantable_objects() -> Result<()> {
    assert_eq!("cluster".parse::<ObjectTarget>()?, ObjectTarget::cluster());
    assert_eq!(
        "project".parse::<ObjectTarget>()?,
        ObjectTarget::selected_project()
    );
    let workload: ObjectTarget = "workload/web".parse()?;
    assert_eq!(workload.kind, ObjectKind::Workload);
    assert_eq!(workload.to_string(), "workload/web");
    for target in [
        "route/web",
        "api_key/ci",
        "hook/scan",
        "egress/web",
        "fault/slow",
    ] {
        assert_eq!(target.parse::<ObjectTarget>()?.to_string(), target);
    }
    assert!("workload".parse::<ObjectTarget>().is_err());
    assert!("cluster/x".parse::<ObjectTarget>().is_err());
    assert!("activity/x".parse::<ObjectTarget>().is_err());
    Ok(())
}

#[test]
fn test_bearers_round_trip_and_reject_malformed_values() -> Result<()> {
    let bearer = Bearer::Token {
        id: TokenId::new(),
        secret: "abc-DEF_123".into(),
    };
    assert_eq!(Bearer::parse(&bearer.encode())?, bearer);
    let session = Bearer::Session {
        id: SessionId::new(),
        secret: "abc".into(),
    };
    assert!(session.encode().starts_with("capsid_session_"));
    assert_eq!(Bearer::parse(&session.encode())?, session);
    assert!(Bearer::parse("capsid_session_nothex_secret").is_err());
    assert!(Bearer::parse("capsid_nothex_secret").is_err());
    assert!(Bearer::parse("token").is_err());
    assert!(Bearer::parse(&format!("capsid_{}_", TokenId::new().simple())).is_err());
    Ok(())
}
