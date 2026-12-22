use capsid_core::{len_u64, testing::Result};
use capsid_model::{ProjectId, bucket::DEFAULT_CONTENT_TYPE};

use super::*;

#[test]
fn test_a_path_names_a_bucket_and_a_decoded_key() -> Result {
    let target = Target::parse(
        "/reports/a%2Fb%3Fc..d%20e",
        Some("uploadId=x&partNumber=2&uploads"),
    )?;
    assert_eq!(target.bucket.as_deref(), Some("reports"));
    assert_eq!(target.key.as_deref(), Some("a/b?c..d e"));
    assert!(target.has("uploads"));
    assert_eq!(target.get("partNumber"), Some("2"));

    let target = Target::parse("/reports/a/b/", None)?;
    assert_eq!(target.key.as_deref(), Some("a/b/"));
    let service = Target::parse("/", None)?;
    assert!(service.bucket.is_none() && service.key.is_none());
    Ok(())
}

#[test]
fn test_xml_text_escapes_and_unescapes() -> Result {
    let text = "a<b>&\"c'";
    assert_eq!(unescape(&escape(text))?, text);
    assert_eq!(unescape("&#x41;&#66;&amp;")?, "AB&");
    assert!(unescape("&unknown;").is_err());
    Ok(())
}

#[test]
fn test_continuation_tokens_carry_any_key() -> Result {
    let key = "logs/ä ?&<x>";
    assert_eq!(untoken(&encoding::hex(key.as_bytes()))?, key);
    assert!(untoken("zz").is_err());
    Ok(())
}

fn multipart(owner: &Arc<()>, parts: &[(u32, &[u8])]) -> Result<Multipart> {
    Ok(Multipart {
        attempt: AttemptId::new(),
        bucket: "reports".parse()?,
        description: Description {
            key: "big".to_owned(),
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
            metadata: BTreeMap::new(),
            conditions: Conditions::default(),
        },
        admitted: Admitted {
            project: ProjectId::DEFAULT,
            most: 0,
            holders: Vec::new(),
        },
        parts: parts
            .iter()
            .map(|(number, content)| {
                let bytes = len_u64(content.len());
                (*number, (ContentDigest::of(content), bytes))
            })
            .collect(),
        owner: Arc::downgrade(owner) as Weak<dyn Any + Send + Sync>,
    })
}

fn completion(parts: &[(u32, &[u8])]) -> String {
    let mut body = String::from("<CompleteMultipartUpload xmlns=\"x\">");
    for (number, content) in parts {
        let _ = write!(
            body,
            "<Part><ETag>{}</ETag><PartNumber>{number}</PartNumber></Part>",
            escape(&etag(&ContentDigest::of(content)))
        );
    }
    body.push_str("</CompleteMultipartUpload>");
    body
}

#[test]
fn test_a_completion_lists_the_sent_parts_in_order() -> Result {
    let sent = multipart(&Arc::new(()), &[(1, b"one"), (2, b"two"), (3, b"three")])?;
    let parts = listed(&completion(&[(1, b"one"), (3, b"three")]), &sent)?;
    assert_eq!(
        parts,
        [
            (ContentDigest::of(b"one"), 3),
            (ContentDigest::of(b"three"), 5)
        ]
    );
    assert!(listed(&completion(&[(2, b"two"), (1, b"one")]), &sent).is_err());
    assert!(listed(&completion(&[(4, b"four")]), &sent).is_err());
    assert!(listed(&completion(&[(1, b"two")]), &sent).is_err());
    assert!(listed(&completion(&[]), &sent).is_err());
    Ok(())
}

#[test]
fn test_a_delete_request_names_its_keys() -> Result {
    let request = "<Delete><Quiet>true</Quiet><Object><Key>a&amp;b</Key></Object><Object><Key>c</Key><ETag>\"x\"</ETag></Object></Delete>";
    let objects = elements(request, "Object");
    assert_eq!(objects.len(), 2);
    assert_eq!(
        unescape(&element(objects[0], "Key").unwrap_or_default())?,
        "a&b"
    );
    assert_eq!(element(request, "Quiet").as_deref(), Some("true"));
    Ok(())
}

#[test]
fn test_one_attempt_cannot_take_every_multipart_upload() -> Result {
    let (multiparts, owner) = (Multiparts::default(), Arc::new(()));
    let attempt = AttemptId::new();
    for _ in 0..MAX_ATTEMPT_MULTIPARTS {
        let mut started = multipart(&owner, &[])?;
        started.attempt = attempt;
        multiparts.start(UploadId::new(), started)?;
    }

    let mut refused = multipart(&owner, &[])?;
    refused.attempt = attempt;
    assert!(multiparts.start(UploadId::new(), refused).is_err());
    multiparts.start(UploadId::new(), multipart(&owner, &[])?)?;
    Ok(())
}

#[test]
fn test_multipart_uploads_go_with_their_sandbox() -> Result {
    let multiparts = Multiparts::default();
    let (gone, kept) = (Arc::new(()), Arc::new(()));
    multiparts.start(UploadId::new(), multipart(&gone, &[])?)?;
    drop(gone);
    multiparts.start(UploadId::new(), multipart(&kept, &[])?)?;
    assert_eq!(lock(&multiparts.0).len(), 1);
    Ok(())
}
