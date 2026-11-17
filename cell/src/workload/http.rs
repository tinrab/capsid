use std::collections::BTreeMap;

use cell_model::AttemptId;
use serde::{Deserialize, Serialize};

use crate::error::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Http {
    pub max_connections: u32,

    pub max_waiting: u32,

    pub max_active: u32,

    pub header_bytes: u32,

    pub body_bytes: u32,

    pub buffer_bytes: u32,

    pub header_timeout_ms: u64,

    pub body_timeout_ms: u64,

    pub activation_timeout_ms: u64,

    pub upstream_timeout_ms: u64,

    pub response_timeout_ms: u64,
}

impl Default for Http {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_waiting: 32,
            max_active: 16,
            header_bytes: 16 * 1024,
            body_bytes: 1024 * 1024,
            buffer_bytes: 8 * 1024 * 1024,
            header_timeout_ms: 10_000,
            body_timeout_ms: 30_000,
            activation_timeout_ms: 60_000,
            upstream_timeout_ms: 30_000,
            response_timeout_ms: 300_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpInspection {
    pub limits: Http,

    pub policy_generation: u64,

    pub accepting: bool,

    pub waiting: u32,

    pub active: BTreeMap<AttemptId, u32>,

    pub failures: BTreeMap<String, u64>,

    pub last_error: Option<String>,
}

impl Http {
    pub fn validate(&self) -> Result<(), Error> {
        if !(1..=128).contains(&self.max_connections)
            || !(1..=128).contains(&self.max_waiting)
            || !(1..=64).contains(&self.max_active)
            || !(8192..=65536).contains(&self.header_bytes)
            || !(1..=8 * 1024 * 1024).contains(&self.body_bytes)
            || !(self.body_bytes..=16 * 1024 * 1024).contains(&self.buffer_bytes)
            || [
                self.header_timeout_ms,
                self.body_timeout_ms,
                self.activation_timeout_ms,
                self.upstream_timeout_ms,
                self.response_timeout_ms,
            ]
            .iter()
            .any(|value| !(1..=3_600_000).contains(value))
        {
            return Err(Error::invalid(
                "invalid HTTP admission limits, body budget, or deadlines",
            ));
        }
        Ok(())
    }

    pub(crate) fn memory_mib(&self) -> u64 {
        // Body collection may temporarily retain both the parser frame and its copy.
        (2 * u64::from(self.buffer_bytes)
            + u64::from(self.max_connections) * (u64::from(self.header_bytes) + 128 * 1024))
            .div_ceil(1024 * 1024)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_http_zero_policy_requires_local_http_publications_and_valid_limits() -> Result {
        let value = serde_json::json!({"name":"api","kind":"service","image":"fixture","replicas":0,
            "http":{},"published_ports":["8080:80"],"egress":"none",
            "autoscale":{"min_replicas":0,"source":{"kind":"http","concurrency_per_replica":1}}});
        let spec: crate::workload::Spec = serde_json::from_value(value.clone())?;
        spec.validate()?;
        assert!(
            spec.template.effective_update().drain_timeout_ms
                >= Http::default().response_timeout_ms + Http::default().upstream_timeout_ms
        );
        assert!(Http::default().memory_mib() > 0);
        for patch in [
            serde_json::json!({"replicas":3}),
            serde_json::json!({"http":null}),
            serde_json::json!({"published_ports":[]}),
            serde_json::json!({"published_ports":["0.0.0.0:8080:80"]}),
            serde_json::json!({"placement":{"mode":"cluster","labels":{}}}),
            serde_json::json!({"http":{"max_waiting":0}}),
            serde_json::json!({"http":{"body_bytes":4096,"buffer_bytes":2048}}),
            serde_json::json!({"autoscale":{"min_replicas":0,"source":{"kind":"http","concurrency_per_replica":0}}}),
        ] {
            let mut invalid = value.clone();
            for (key, replacement) in patch.as_object().ok_or("invalid patch")? {
                invalid[key] = replacement.clone();
            }
            let invalid: crate::workload::Spec = serde_json::from_value(invalid)?;
            assert!(invalid.validate().is_err(), "accepted {patch}");
        }
        Ok(())
    }
}
