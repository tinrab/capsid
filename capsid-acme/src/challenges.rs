use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;

// The TLS-ALPN-01 challenges the leader's orders wait on: the SHA-256 digest
// of each host's key authorization, which an edge asks for when the CA
// connects to it.
#[derive(Debug, Clone, Default)]
pub struct Challenges(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl Challenges {
    pub fn answer(&self, host: &str) -> Option<Vec<u8>> {
        lock(&self.0).get(host).cloned()
    }

    // Holds the challenge until the returned value is dropped.
    pub(crate) fn hold(&self, host: &str, digest: Vec<u8>) -> Held {
        lock(&self.0).insert(host.to_owned(), digest);
        Held {
            challenges: self.clone(),
            host: host.to_owned(),
        }
    }
}

pub(crate) struct Held {
    challenges: Challenges,

    host: String,
}

impl Drop for Held {
    fn drop(&mut self) {
        lock(&self.challenges.0).remove(&self.host);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_challenge_lasts_while_it_is_held() {
        let challenges = Challenges::default();
        let held = challenges.hold("shop.example.com", vec![1; 32]);
        assert_eq!(challenges.answer("shop.example.com"), Some(vec![1; 32]));
        assert_eq!(challenges.answer("other.example.com"), None);
        drop(held);
        assert_eq!(challenges.answer("shop.example.com"), None);
    }
}
