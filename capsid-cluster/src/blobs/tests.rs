use capsid_core::{Category, testing::Result};
use capsid_guest_gateway::blobs::{BlobAccess, VOUCHER_TTL};
use capsid_identity::{Signatory, testing::certify};
use capsid_model::{UploadId, time::UnixMillis};
use capsid_protocol::ContentDigest;

use super::*;

async fn step(holders: &BlobHolders, most: u64, step: BlobStep) -> Result<BlobReply> {
    let request = HolderRequest {
        project: ProjectId::DEFAULT,
        most,
        step,
        voucher: None,
    };
    Ok(serve(holders, request).await?)
}

#[tokio::test]
async fn test_a_holder_takes_uploads_and_pieces_and_serves_reads() -> Result {
    let directory = tempfile::tempdir()?;
    let holders = BlobHolders::new(StateRoot::new(directory.path()));
    let upload = UploadId::new();
    let append = BlobStep::Append {
        upload,
        offset: 0,
        data: b"one".to_vec(),
    };
    assert!(matches!(
        step(&holders, 10, append).await?,
        BlobReply::Held(3)
    ));
    let BlobReply::Blob { digest, bytes } = step(&holders, 10, BlobStep::Finish { upload }).await?
    else {
        return Err("expected a blob".into());
    };
    assert_eq!((digest.clone(), bytes), (ContentDigest::of(b"one"), 3));

    // A piece under a known digest, then a join of both blobs.
    let two = ContentDigest::of(b"two");
    let receive = |offset, data: &[u8]| BlobStep::Receive {
        digest: two.clone(),
        bytes: 3,
        offset,
        data: data.to_vec(),
    };
    assert!(matches!(
        step(&holders, 0, receive(0, b"")).await?,
        BlobReply::Held(0)
    ));
    assert!(matches!(
        step(&holders, 0, receive(0, b"tw")).await?,
        BlobReply::Held(2)
    ));
    assert!(matches!(
        step(&holders, 0, receive(2, b"o")).await?,
        BlobReply::Held(3)
    ));
    let join = BlobStep::Join {
        upload: UploadId::new(),
        parts: vec![digest, two],
    };
    let BlobReply::Blob { digest, bytes } = step(&holders, 10, join).await? else {
        return Err("expected a blob".into());
    };
    assert_eq!(bytes, 6);
    let read = BlobStep::Read { digest, offset: 2 };
    let BlobReply::Data(data) = step(&holders, 0, read).await? else {
        return Err("expected data".into());
    };
    assert_eq!(data, b"etwo");

    // An upload past the most an object holds is refused.
    let large = BlobStep::Append {
        upload: UploadId::new(),
        offset: 0,
        data: vec![0; 11],
    };
    assert!(step(&holders, 10, large).await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_another_workers_step_needs_a_voucher_that_covers_it() -> Result {
    let directory = tempfile::tempdir()?;
    let holders = BlobHolders::new(StateRoot::new(directory.path()));
    let (signatory, now) = (Signatory::default(), UnixMillis::now());
    let cluster = certify(&signatory, now)?.info;
    let (from, project) = (NodeId::new(), ProjectId::new());
    let digest = ContentDigest::of(b"one");
    let sign = |project, digest: &ContentDigest| {
        let grant = BlobGrant {
            project,
            access: BlobAccess::Read {
                digest: digest.clone(),
            },
        };
        signatory.sign(grant, vec![from], now, VOUCHER_TTL)
    };
    let checked = |from, voucher| {
        let request = HolderRequest {
            project,
            most: 0,
            step: BlobStep::Read {
                digest: digest.clone(),
                offset: 0,
            },
            voucher,
        };
        check(&holders.root, &cluster, from, &request)
    };
    let good = sign(project, &digest)?;
    checked(from, Some(good.clone()))?;
    let refused = [
        checked(from, None),
        checked(NodeId::new(), Some(good)),
        checked(from, Some(sign(ProjectId::DEFAULT, &digest)?)),
        checked(from, Some(sign(project, &ContentDigest::of(b"two"))?)),
    ];
    for refused in refused {
        let error = refused
            .err()
            .ok_or("a step without its voucher was taken")?;
        assert_eq!(error.category(), Category::PermissionDenied);
    }
    Ok(())
}
