use std::collections::BTreeSet;

use capsid_model::{
    change::EgressEdit,
    egress::{AllowedHost, SecretHost},
};

use crate::{
    access::{Policy, Reach, SecretRule},
    error::{Error, Result},
};

impl Policy {
    // What is denied goes first, so that one change can replace what a host
    // gets.
    pub fn edit(&mut self, edit: &EgressEdit) -> Result<()> {
        for host in &edit.deny {
            self.deny(host)?;
        }

        if !edit.allow.is_empty() {
            self.listed("--allow-host")?
                .extend(edit.allow.iter().cloned());
        }

        for at in &edit.secrets {
            self.put_secret(at);
        }
        Ok(())
    }

    fn listed(&mut self, option: &str) -> Result<&mut BTreeSet<AllowedHost>> {
        match &mut self.reach {
            Reach::Only(hosts) => Ok(hosts),
            Reach::Public | Reach::Any => Err(Error::invalid(format!(
                "the sandbox reaches every host, so `{option}` changes nothing; close it first with `--egress closed`"
            ))),
        }
    }

    fn deny(&mut self, denied: &AllowedHost) -> Result<()> {
        let rules = self.secrets.len();
        self.secrets
            .retain(|rule| rule.port != denied.port || !denied.host.covers(&rule.host));
        let without_secret = rules != self.secrets.len();
        let hosts = self.listed("--deny-host")?;
        let reached = hosts.len();
        hosts.retain(|allowed| !denied.covers(allowed));
        let unlisted = reached != hosts.len();
        if let Some(wider) = hosts.iter().find(|allowed| allowed.covers(denied)) {
            return Err(Error::invalid(format!(
                "{denied} stays reachable through {wider}, which is allowed too"
            )));
        }

        if !unlisted && !without_secret {
            return Err(Error::invalid(format!(
                "{denied} isn't among the hosts that the sandbox may reach"
            )));
        }
        Ok(())
    }

    // Takes the place of what goes into the same header at the host.
    fn put_secret(&mut self, at: &SecretHost) {
        let rule = SecretRule::from(at);
        self.secrets.retain(|old| {
            old.host != rule.host
                || old.port != rule.port
                || old.form.header() != rule.form.header()
        });
        self.secrets.push(rule);
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_denied_host_is_no_longer_reached_in_any_way() -> Result {
        let mut policy = Policy::closed();
        policy.edit(&EgressEdit {
            allow: ["pypi.org".parse()?, "*.example.com".parse()?].into(),
            secrets: ["token@api.example.com".parse()?, "key@other.org".parse()?].into(),
            deny: BTreeSet::new(),
        })?;

        let deny = |host: &str| -> Result<EgressEdit> {
            Ok(EgressEdit {
                deny: [host.parse()?].into(),
                ..EgressEdit::default()
            })
        };
        let before = policy.clone();
        assert!(policy.clone().edit(&deny("api.example.com")?).is_err());
        assert!(policy.clone().edit(&deny("nowhere.org")?).is_err());
        assert!(Policy::public().edit(&deny("pypi.org")?).is_err());
        assert_eq!(policy, before);

        for host in ["pypi.org", "*.example.com", "other.org"] {
            policy.edit(&deny(host)?)?;
        }
        assert_eq!(policy, Policy::closed());
        Ok(())
    }
}
