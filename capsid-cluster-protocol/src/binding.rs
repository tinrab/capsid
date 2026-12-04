use capsid_error::{Error, Result};
use capsid_identity::{MemberInfo, PeerDigest};
use capsid_model::{ClusterId, NodeId, RequestId, cluster::Role, time::UnixMillis, versions};
use capsid_p2p::{Identity as PeerIdentity, PeerId};
use serde::{Deserialize, Serialize};

const SIGNING_CONTEXT: &[u8] = b"capsid-management-peer-binding-v1\0";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindRequest {
    pub version: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub peer: PeerId,

    pub request_id: RequestId,

    pub certificate_sha256: PeerDigest,

    #[serde(with = "capsid_protocol::encoding")]
    pub public_key: Vec<u8>,

    #[serde(with = "capsid_protocol::encoding")]
    pub signature: Vec<u8>,
}

impl BindRequest {
    pub fn sign(
        identity: &PeerIdentity,
        member: &MemberInfo,
        request_id: RequestId,
    ) -> Result<Self> {
        let mut request = Self {
            version: versions::STATE_RECORD,
            cluster: member.cluster,
            node: member.node,
            role: member.role,
            peer: identity.peer_id(),
            request_id,
            certificate_sha256: member.certificate_sha256.clone(),
            public_key: identity.public_key(),
            signature: Vec::new(),
        };
        request.signature = identity.sign(&request.signing_bytes()?)?;
        Ok(request)
    }

    fn signing_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = SIGNING_CONTEXT.to_vec();
        bytes.extend(serde_json::to_vec(&(
            self.version,
            self.cluster,
            self.node,
            self.role,
            self.peer,
            self.request_id,
            &self.certificate_sha256,
        ))?);
        Ok(bytes)
    }

    pub fn verify(&self, member: &MemberInfo) -> Result<()> {
        if self.version != versions::STATE_RECORD
            || self.cluster != member.cluster
            || self.node != member.node
            || self.role != member.role
            || self.certificate_sha256 != member.certificate_sha256
        {
            return Err(Error::denied(
                "peer binding differs from the authenticated enrollment identity",
            ));
        }
        Ok(PeerIdentity::verify(
            self.peer,
            &self.public_key,
            &self.signing_bytes()?,
            &self.signature,
        )?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub version: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub peer: PeerId,

    pub certificate_sha256: PeerDigest,

    pub expires_at: UnixMillis,

    pub generation: u64,

    pub revoked: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub version: u32,

    pub peer: PeerId,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceRequest {
    pub expected: PeerId,

    pub binding: BindRequest,
}
