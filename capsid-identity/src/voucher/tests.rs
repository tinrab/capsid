use capsid_core::{Category, testing::Result};

use super::*;
use crate::{
    CERT_TTL,
    authority::{CertificateAuthority, SigningRequest, bootstrap},
    controller::ControllerCertificates,
};

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

const VOUCHER_TTL: Duration = Duration::from_mins(1);

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Door {
    room: u32,
}

impl Vouched for Door {
    const PURPOSE: Purpose = Purpose::Attachment;
}

// The same words for another thing.
#[derive(Debug, Serialize, Deserialize)]
struct Window {
    room: u32,
}

impl Vouched for Window {
    const PURPOSE: Purpose = Purpose::LateRenewal;
}

fn signatory(authority: &CertificateAuthority, node: NodeId, role: Role) -> Result<Signatory> {
    let SigningRequest { csr, key } = SigningRequest::generate()?;
    let certificates = ControllerCertificates {
        member: authority.sign(node, role, &csr, NOW, CERT_TTL)?,
        ..authority.certify_controller(node, None, &csr, NOW)?
    };
    let signatory = Signatory::default();
    signatory.install(ControllerCredentials { certificates, key })?;
    Ok(signatory)
}

fn refused<T: Vouched>(
    voucher: &Voucher,
    cluster: &Info,
    bearer: Option<NodeId>,
    now: UnixMillis,
) -> bool {
    voucher
        .open::<T>(cluster, bearer, now)
        .is_err_and(|error| error.category() == Category::PermissionDenied)
}

#[test]
fn test_a_voucher_opens_one_thing_for_its_bearers_while_it_lasts() -> Result {
    let (identity, authority) = bootstrap(NodeId::new(), None, NOW)?;
    let cluster = &identity.info;
    let signatory = signatory(&authority, identity.node, Role::Controller)?;
    let bearer = NodeId::new();
    let voucher = signatory.sign(Door { room: 7 }, vec![bearer], NOW, VOUCHER_TTL)?;
    let voucher: Voucher = serde_json::from_slice(&serde_json::to_vec(&voucher)?)?;

    let opened = voucher.open::<Door>(cluster, Some(bearer), NOW)?;
    assert_eq!(opened.grant, Door { room: 7 });
    assert_eq!(opened.issuer, identity.node);

    assert!(refused::<Door>(&voucher, cluster, Some(NodeId::new()), NOW));
    assert!(refused::<Door>(&voucher, cluster, None, NOW));
    assert!(refused::<Door>(
        &voucher,
        cluster,
        Some(bearer),
        NOW + VOUCHER_TTL
    ));
    assert!(refused::<Window>(&voucher, cluster, Some(bearer), NOW));

    let (stranger, _) = bootstrap(NodeId::new(), None, NOW)?;
    assert!(refused::<Door>(&voucher, &stranger.info, Some(bearer), NOW));
    Ok(())
}

#[test]
fn test_a_voucher_without_bearers_is_only_for_a_connection_without_a_certificate() -> Result {
    let (identity, authority) = bootstrap(NodeId::new(), None, NOW)?;
    let voucher = signatory(&authority, identity.node, Role::Controller)?.sign(
        Door { room: 7 },
        Vec::new(),
        NOW,
        VOUCHER_TTL,
    )?;
    assert!(voucher.open::<Door>(&identity.info, None, NOW).is_ok());
    assert!(refused::<Door>(
        &voucher,
        &identity.info,
        Some(NodeId::new()),
        NOW
    ));
    Ok(())
}

#[test]
fn test_a_changed_voucher_and_one_that_no_controller_signed_are_refused() -> Result {
    let (identity, authority) = bootstrap(NodeId::new(), None, NOW)?;
    let cluster = &identity.info;
    let voucher = signatory(&authority, identity.node, Role::Controller)?.sign(
        Door { room: 7 },
        Vec::new(),
        NOW,
        VOUCHER_TTL,
    )?;
    let changed = String::from_utf8(voucher.statement.clone())?.replace(":7", ":8");
    let changed = Voucher {
        statement: changed.into_bytes(),
        ..voucher.clone()
    };
    assert_ne!(changed, voucher);
    assert!(refused::<Door>(&changed, cluster, None, NOW));

    let worker = signatory(&authority, identity.node, Role::Worker)?.sign(
        Door { room: 7 },
        Vec::new(),
        NOW,
        VOUCHER_TTL,
    )?;
    assert!(refused::<Door>(&worker, cluster, None, NOW));

    // A controller's certificate ends, and its vouchers with it.
    let long = signatory(&authority, identity.node, Role::Controller)?.sign(
        Door { room: 7 },
        Vec::new(),
        NOW,
        2 * CERT_TTL,
    )?;
    assert!(long.open::<Door>(cluster, None, NOW).is_ok());
    assert!(refused::<Door>(&long, cluster, None, NOW + CERT_TTL));
    Ok(())
}

#[test]
fn test_the_same_words_are_signed_once_until_half_of_their_time_is_over() -> Result {
    let (identity, authority) = bootstrap(NodeId::new(), None, NOW)?;
    let signatory = signatory(&authority, identity.node, Role::Controller)?;
    let bearer = NodeId::new();
    let sign =
        |room, bearer, now| signatory.sign_once(Door { room }, vec![bearer], now, VOUCHER_TTL);
    let voucher = sign(7, bearer, NOW)?;
    assert_eq!(sign(7, bearer, NOW + VOUCHER_TTL / 3)?, voucher);
    assert_ne!(sign(8, bearer, NOW)?, voucher);
    assert_ne!(sign(7, NodeId::new(), NOW)?, voucher);

    let later = NOW + VOUCHER_TTL / 2;
    let renewed = sign(7, bearer, later)?;
    assert_ne!(renewed, voucher);
    renewed.open::<Door>(&identity.info, Some(bearer), NOW + VOUCHER_TTL)?;
    Ok(())
}
