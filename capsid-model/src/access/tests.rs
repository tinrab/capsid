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
