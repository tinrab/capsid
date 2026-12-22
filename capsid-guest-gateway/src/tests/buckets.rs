use capsid_core::{Category, len_u64, testing::Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    Instance, InstanceSpec, Name, RequestId,
    bucket::{
        Access, Binding, Conditions, CopyObject, DEFAULT_CONTENT_TYPE, NoneMatch, Object, Write,
    },
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{
    ControllerStore, WorkerContact,
    testing::{keyring, new_instance, node, spec, store},
};

use crate::{BucketOperation, GuestCall, GuestOperation, GuestReply, execute};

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

struct World {
    _root: tempfile::TempDir,

    root: StateRoot,

    store: ControllerStore,

    keyring: Keyring,

    guest: Instance,
}

impl World {
    fn create() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let mut store = store()?;
        let keyring = keyring(&mut store)?;
        let now = UnixMillis::now();
        for name in ["reports", "logs", "hidden"] {
            store.create_bucket(RequestId::new(), &name.parse()?, now)?;
        }
        store.put_object(
            "reports",
            &write("a/b?c..d", b"report"),
            &[node()],
            None,
            now,
        )?;
        store.put_object("hidden", &write("secret", b"secret"), &[node()], None, now)?;
        store.place_blobs(&[WorkerContact {
            node: node(),
            online: true,
            silent_ms: 0,
            labels: Default::default(),
            ingress: false,
        }])?;
        let guest = store
            .create_instance(new_instance(
                RequestId::new(),
                InstanceSpec {
                    buckets: vec![
                        binding("reports", Access::Write)?,
                        binding("logs", Access::Read)?,
                    ],
                    ..spec("agent")
                },
            ))?
            .instance;
        Ok(Self {
            root: StateRoot::new(directory.path()),
            _root: directory,
            store,
            keyring,
            guest,
        })
    }

    fn execute(&mut self, operation: GuestOperation) -> capsid_error::Result<GuestReply> {
        let call = GuestCall {
            instance: self.guest.id,
            attempt: self.guest.attempt,
            script: None,
            operation,
        };
        execute(
            &self.root,
            &mut self.store,
            &self.keyring,
            node(),
            &call,
            UnixMillis::now(),
        )
    }

    fn call(&mut self, bucket: &str, operation: BucketOperation) -> Result<GuestReply> {
        let bucket: Name = bucket.parse()?;
        Ok(self.execute(GuestOperation::Bucket { bucket, operation })?)
    }

    fn refusal(&mut self, bucket: &str, operation: BucketOperation) -> Result<Category> {
        let bucket: Name = bucket.parse()?;
        match self.execute(GuestOperation::Bucket { bucket, operation }) {
            Ok(_) => Err("the call succeeded".into()),
            Err(error) => Ok(error.category()),
        }
    }
}

#[test]
fn test_a_guest_uses_only_the_buckets_its_launch_binds() -> Result {
    let mut world = World::create()?;
    let head = |key: &str| BucketOperation::Head {
        key: key.to_owned(),
    };
    let GuestReply::Object(object) = world.call("reports", head("a/b?c..d"))? else {
        return Err("expected an object".into());
    };
    assert_eq!(object.bytes, 6);
    assert_eq!(
        world.refusal("hidden", head("secret"))?,
        Category::PermissionDenied
    );

    let put = BucketOperation::Put {
        request: None,
        write: write("entry", b"log"),
        holders: vec![node()],
    };
    assert_eq!(world.refusal("logs", put)?, Category::PermissionDenied);

    let GuestReply::Buckets(bound) = world.execute(GuestOperation::Buckets)? else {
        return Err("expected buckets".into());
    };
    let names: Vec<_> = bound.iter().map(|bucket| bucket.name.as_str()).collect();
    assert_eq!(names, ["reports", "logs"]);
    Ok(())
}

#[test]
fn test_a_read_names_a_blob_of_the_bucket() -> Result {
    let mut world = World::create()?;
    let admit = |content: &[u8]| BucketOperation::Admit {
        access: Access::Read,
        digest: Some(ContentDigest::of(content)),
        bytes: None,
    };
    let GuestReply::Admitted { most, holders, .. } = world.call("reports", admit(b"report"))?
    else {
        return Err("expected an admission".into());
    };
    assert_eq!((most, holders), (0, vec![node()]));
    // The blob of another bucket of the project is not the guest's to read.
    assert_eq!(
        world.refusal("reports", admit(b"secret"))?,
        Category::NotFound
    );
    assert_eq!(world.refusal("logs", admit(b"report"))?, Category::NotFound);

    let send = BucketOperation::Admit {
        access: Access::Write,
        digest: None,
        bytes: Some(1),
    };
    assert_eq!(
        world.refusal("logs", send.clone())?,
        Category::PermissionDenied
    );
    let GuestReply::Admitted { most, holders, .. } = world.call("reports", send)? else {
        return Err("expected an admission".into());
    };
    // The writer's own worker takes the upload.
    assert!(most > 0);
    assert_eq!(holders, vec![node()]);
    Ok(())
}

#[test]
fn test_conditions_and_copies_hold_for_guests() -> Result {
    let mut world = World::create()?;
    let mut create_only = write("a/b?c..d", b"other");
    create_only.conditions.if_none_match = Some(NoneMatch::Any);
    let put = BucketOperation::Put {
        request: None,
        write: create_only,
        holders: vec![node()],
    };
    assert_eq!(world.refusal("reports", put)?, Category::PreconditionFailed);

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
        world.refusal("reports", stolen)?,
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
    let GuestReply::Object(copied) = world.call("reports", within)? else {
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
        world.refusal("reports", delete)?,
        Category::PreconditionFailed
    );
    Ok(())
}
