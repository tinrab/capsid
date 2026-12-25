use capsid_core::{Category, len_u64, testing::Result};
use capsid_identity::testing::certify;
use capsid_model::{
    InstanceSpec, NodeId, RequestId, UploadId, Valid,
    bucket::{
        Access, Binding, Conditions, CopyObject, DEFAULT_CONTENT_TYPE, NoneMatch, Object, Write,
    },
    script::{Module, ModuleKind, Spec},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{
    ControllerStore, WorkerContact,
    testing::{new_instance, node, scripts::script_host_replica, spec},
};
use serde_json::json;

use super::World;
use crate::{
    Admitted, BlobAdmission, BucketOperation, GuestOperation, GuestReply,
    blobs::{BlobAccess, BlobGrant},
};

fn write(key: &str, content: &[u8]) -> Write {
    Write {
        key: key.to_owned(),
        digest: ContentDigest::of(content),
        bytes: len_u64(content.len()),
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        metadata: Default::default(),
        conditions: Conditions::default(),
    }
}

fn binding(name: &str, access: Access) -> Result<Binding> {
    Ok(Binding {
        name: name.parse()?,
        access,
        bucket: None,
    })
}

// Buckets with their objects, whose blobs the guest's worker holds.
fn fill(store: &mut ControllerStore) -> Result {
    let now = UnixMillis::now();
    for name in ["reports", "logs", "hidden"] {
        store.create_bucket(RequestId::new(), &name.parse()?, now)?;
    }
    store.put_object(
        "reports",
        Valid::create(write("a/b?c..d", b"report"))?,
        &[node()],
        None,
        now,
    )?;
    store.put_object(
        "hidden",
        Valid::create(write("secret", b"secret"))?,
        &[node()],
        None,
        now,
    )?;
    store.place_blobs(&[WorkerContact {
        node: node(),
        online: true,
        silent_ms: 0,
        labels: Default::default(),
        ingress: false,
    }])?;
    Ok(())
}

fn world() -> Result<World> {
    World::create(|store, _| {
        fill(store)?;
        Ok(new_instance(
            RequestId::new(),
            InstanceSpec {
                buckets: vec![
                    binding("reports", Access::Write)?,
                    binding("logs", Access::Read)?,
                ],
                ..spec("agent")
            },
        ))
    })
}

fn on(bucket: &str, operation: BucketOperation) -> Result<GuestOperation> {
    Ok(GuestOperation::Bucket {
        bucket: bucket.parse()?,
        operation,
    })
}

fn head(key: &str) -> BucketOperation {
    BucketOperation::Head {
        key: key.to_owned(),
    }
}

#[test]
fn test_a_guest_uses_only_the_buckets_its_launch_binds() -> Result {
    let mut world = world()?;
    let GuestReply::Object(object) = world.execute(on("reports", head("a/b?c..d"))?)? else {
        return Err("expected an object".into());
    };
    assert_eq!(object.bytes, 6);
    assert_eq!(
        world.refusal(on("hidden", head("secret"))?)?,
        Category::PermissionDenied
    );

    let put = BucketOperation::Put {
        request: None,
        write: write("entry", b"log"),
        holders: vec![node()],
    };
    assert_eq!(world.refusal(on("logs", put)?)?, Category::PermissionDenied);

    let GuestReply::Buckets(bound) = world.execute(GuestOperation::Buckets)? else {
        return Err("expected buckets".into());
    };
    let names: Vec<_> = bound.iter().map(|bucket| bucket.name.as_str()).collect();
    assert_eq!(names, ["logs", "reports"]);
    Ok(())
}

#[test]
fn test_a_script_uses_only_the_buckets_its_own_version_binds() -> Result {
    let mut world = World::create(|store, _| {
        fill(store)?;
        for (name, bucket) in [("writer", "reports"), ("other", "hidden")] {
            let spec: Spec = serde_json::from_value(json!({
                "name": name, "main": "index.js", "buckets": {"FILES": bucket},
            }))?;
            let module = Module {
                name: "index.js".to_owned(),
                kind: ModuleKind::Esm,
                source: "export default {}".to_owned(),
            };
            let now = UnixMillis::now();
            let version =
                store.deploy_script(RequestId::new(), Valid::create(spec)?, vec![module], now)?;
            store.observe_script_version(version.id, None, now)?;
        }
        Ok(script_host_replica(store)?.1)
    })?;
    world.script = Some("writer".to_owned());
    assert!(matches!(
        world.execute(on("reports", head("a/b?c..d"))?)?,
        GuestReply::Object(_)
    ));
    let put = BucketOperation::Put {
        request: None,
        write: write("entry", b"report"),
        holders: vec![node()],
    };
    world.execute(on("reports", put)?)?;
    // Another script of the project binds this one.
    assert_eq!(
        world.refusal(on("hidden", head("secret"))?)?,
        Category::PermissionDenied
    );

    let GuestReply::Buckets(bound) = world.execute(GuestOperation::Buckets)? else {
        return Err("expected buckets".into());
    };
    let names: Vec<_> = bound.iter().map(|bucket| bucket.name.as_str()).collect();
    assert_eq!(names, ["reports"]);

    // The host itself binds none.
    world.script = None;
    assert_eq!(
        world.refusal(on("reports", head("a/b?c..d"))?)?,
        Category::PermissionDenied
    );
    Ok(())
}

#[test]
fn test_a_read_names_a_blob_of_the_bucket() -> Result {
    let mut world = world()?;
    let admit = |content: &[u8]| {
        BucketOperation::Admit(BlobAdmission::Read {
            digest: ContentDigest::of(content),
        })
    };
    let GuestReply::Admitted(Admitted { most, holders, .. }) =
        world.execute(on("reports", admit(b"report"))?)?
    else {
        return Err("expected an admission".into());
    };
    assert_eq!((most, holders), (0, vec![node()]));
    // The blob of another bucket of the project is not the guest's to read.
    assert_eq!(
        world.refusal(on("reports", admit(b"secret"))?)?,
        Category::NotFound
    );
    assert_eq!(
        world.refusal(on("logs", admit(b"report"))?)?,
        Category::NotFound
    );

    let send = BucketOperation::Admit(BlobAdmission::Upload {
        upload: UploadId::new(),
        bytes: Some(1),
    });
    assert_eq!(
        world.refusal(on("logs", send.clone())?)?,
        Category::PermissionDenied
    );
    let GuestReply::Admitted(Admitted { most, holders, .. }) =
        world.execute(on("reports", send)?)?
    else {
        return Err("expected an admission".into());
    };
    // The writer's own worker takes the upload.
    assert!(most > 0);
    assert_eq!(holders, vec![node()]);
    Ok(())
}

#[test]
fn test_conditions_and_copies_hold_for_guests() -> Result {
    let mut world = world()?;
    let mut create_only = write("a/b?c..d", b"other");
    create_only.conditions.if_none_match = Some(NoneMatch::Any);
    let put = BucketOperation::Put {
        request: None,
        write: create_only,
        holders: vec![node()],
    };
    assert_eq!(
        world.refusal(on("reports", put)?)?,
        Category::PreconditionFailed
    );

    let stolen = BucketOperation::Copy {
        request: None,
        copy: CopyObject {
            source_bucket: "hidden".parse()?,
            source_key: "secret".to_owned(),
            key: "stolen".to_owned(),
            content_type: None,
            metadata: None,
            conditions: Conditions::default(),
        },
    };
    // A copy reads its source through a binding too.
    assert_eq!(
        world.refusal(on("reports", stolen)?)?,
        Category::PermissionDenied
    );

    let within = BucketOperation::Copy {
        request: None,
        copy: CopyObject {
            source_bucket: "reports".parse()?,
            source_key: "a/b?c..d".to_owned(),
            key: "copy".to_owned(),
            content_type: None,
            metadata: None,
            conditions: Conditions::default(),
        },
    };
    let GuestReply::Object(copied) = world.execute(on("reports", within)?)? else {
        return Err("expected an object".into());
    };
    let copied: Object = *copied;
    assert_eq!(copied.digest, ContentDigest::of(b"report"));

    let delete = BucketOperation::Delete {
        key: "copy".to_owned(),
        conditions: Conditions {
            if_match: Some(ContentDigest::of(b"other")),
            if_none_match: None,
        },
    };
    assert_eq!(
        world.refusal(on("reports", delete)?)?,
        Category::PreconditionFailed
    );
    Ok(())
}

#[test]
fn test_each_admission_vouches_for_its_own_bytes_to_those_that_move_them() -> Result {
    let mut world = world()?;
    let now = UnixMillis::now();
    let digest = ContentDigest::of(b"report");
    let read = BlobAdmission::Read {
        digest: digest.clone(),
    };
    let admit = |world: &mut World, admission: &BlobAdmission| -> Result<Admitted> {
        let operation = BucketOperation::Admit(admission.clone());
        let GuestReply::Admitted(admitted) = world.execute(on("reports", operation)?)? else {
            return Err("expected an admission".into());
        };
        Ok(admitted)
    };
    // Without a cluster there is nobody to show it to.
    assert!(admit(&mut world, &read)?.voucher.is_none());

    let identity = certify(&world.store.authority().signatory(), now)?;
    let (upload, others) = (UploadId::new(), [NodeId::new(), NodeId::new()]);
    let write = BlobAdmission::Write {
        digest: digest.clone(),
        bytes: 6,
        holders: others.to_vec(),
    };
    let send = BlobAdmission::Upload {
        upload,
        bytes: Some(6),
    };
    for admission in [read, send, write] {
        let Admitted {
            project,
            most,
            voucher,
            ..
        } = admit(&mut world, &admission)?;
        let voucher = voucher.ok_or("no voucher")?;
        let digest = digest.clone();
        let (access, copied) = match admission {
            BlobAdmission::Read { .. } => (BlobAccess::Read { digest }, false),
            BlobAdmission::Upload { .. } => (BlobAccess::Upload { upload, most }, false),
            BlobAdmission::Write { bytes, .. } => (BlobAccess::Write { digest, bytes }, true),
        };
        let opened = voucher.open::<BlobGrant>(&identity.info, Some(node()), now)?;
        assert_eq!(opened.grant, BlobGrant { project, access });
        // The holders of a new blob copy it from each other.
        for other in others {
            let opened = voucher.open::<BlobGrant>(&identity.info, Some(other), now);
            assert_eq!(opened.is_ok(), copied);
        }
    }

    let crowd = BlobAdmission::Write {
        digest,
        bytes: 6,
        holders: (0..4).map(|_| NodeId::new()).collect(),
    };
    assert_eq!(
        world.refusal(on("reports", BucketOperation::Admit(crowd))?)?,
        Category::InvalidInput
    );
    Ok(())
}
