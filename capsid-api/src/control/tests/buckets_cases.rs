use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let core = &mut world.core;
    let target = || world.reports.id.to_string();
    let key = || "a.txt".to_owned();
    cases.empty(&[route::BUCKETS], dispatch(buckets::List, core))?;
    cases.hidden(
        &[route::BUCKET],
        dispatch(buckets::Get { target: target() }, core),
    );
    let remove = buckets::Remove {
        target: target(),
        request_id: RequestId::new(),
    };
    cases.hidden(&[route::BUCKET_REMOVE], dispatch(remove, core));
    let admit = buckets::Admit {
        target: target(),
        digest: ContentDigest::of(b"b"),
        bytes: 1,
    };
    cases.hidden(&[route::BUCKET_BLOBS], dispatch(admit, core));
    let put = buckets::Put {
        target: target(),
        request: bucket::PutRequest {
            request_id: None,
            write: bucket::Write {
                key: key(),
                digest: ContentDigest::of(b"b"),
                bytes: 1,
                content_type: bucket::DEFAULT_CONTENT_TYPE.to_owned(),
                metadata: Default::default(),
                conditions: Default::default(),
            },
        },
        holders: Vec::new(),
    };
    cases.hidden(&[route::BUCKET_OBJECTS], dispatch(put, core));
    let head = buckets::Head {
        target: target(),
        key: key(),
    };
    cases.hidden(&[route::BUCKET_HEAD], dispatch(head, core));
    let delete = buckets::Delete {
        target: target(),
        key: key(),
        conditions: Default::default(),
    };
    cases.hidden(&[route::BUCKET_OBJECTS], dispatch(delete, core));
    let copy = buckets::Duplicate {
        target: target(),
        request: bucket::CopyRequest {
            request_id: None,
            copy: bucket::CopyObject {
                source_bucket: valid_name("reports"),
                source_key: key(),
                key: "b.txt".to_owned(),
                content_type: None,
                metadata: None,
                conditions: Default::default(),
            },
        },
    };
    cases.hidden(&[route::BUCKET_COPY], dispatch(copy, core));
    let list = buckets::ListObjects {
        target: target(),
        query: Default::default(),
    };
    cases.hidden(&[route::BUCKET_LIST], dispatch(list, core));
    Ok(())
}
