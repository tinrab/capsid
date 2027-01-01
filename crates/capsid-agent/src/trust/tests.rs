use std::{fs, fs::File, io::Read as _, os::unix::fs::symlink};

use tar::Archive;

use super::*;
use crate::layer;

const IMAGE_BUNDLE: &str = "/etc/ca-certificates/extracted/tls-ca-bundle.pem";

#[test]
fn test_a_commit_leaves_out_what_makes_an_image_trust_the_gateway() -> Result<()> {
    let certificate = encoding::pem("CERTIFICATE", b"the gateway");
    let others = encoding::pem("CERTIFICATE", b"another root");
    let image = tempfile::tempdir()?;
    let at = |path: &str| image.path().join(path.trim_start_matches('/'));
    fs::create_dir_all(at("/etc/ca-certificates/extracted"))?;
    fs::create_dir_all(at("/etc/ca-certificates/trust-source/anchors"))?;
    fs::create_dir_all(at("/etc/ssl/certs"))?;
    fs::write(at(IMAGE_BUNDLE), &others)?;
    symlink(
        "../../ca-certificates/extracted/tls-ca-bundle.pem",
        at("/etc/ssl/certs/ca-certificates.crt"),
    )?;
    fs::write(at("/etc/own.pem"), &others)?;

    let state = tempfile::tempdir()?;
    let directory = File::open(state.path())?;
    let root = ApplicationRoot::open(image.path())?;
    let mut env = BTreeMap::from([
        ("CURL_CA_BUNDLE".to_owned(), "/etc/own.pem".to_owned()),
        ("REQUESTS_CA_BUNDLE".to_owned(), "/etc/ssl/certs".to_owned()),
    ]);
    let trust = Trust::establish(&root, &directory, &certificate)?;
    trust.configure(&root, &mut env)?;
    let joined = format!("{others}{certificate}");
    assert_eq!(fs::read_to_string(at(IMAGE_BUNDLE))?, joined);
    for name in ["CURL_CA_BUNDLE", "SSL_CERT_FILE"] {
        assert_eq!(fs::read_to_string(at(&env[name]))?, joined);
    }
    assert_eq!(env["REQUESTS_CA_BUNDLE"], "/etc/ssl/certs");

    let record =
        Record::load(&directory)?.ok_or_else(|| Error::internal("nothing records what changed"))?;
    let files = |record: &Record| -> Result<BTreeMap<String, String>> {
        let mut layer = Vec::new();
        layer::write(image.path(), Some(record), &mut layer, u64::MAX)?;
        let mut files = BTreeMap::new();
        for entry in Archive::new(layer.as_slice()).entries()? {
            let mut entry = entry?;
            if entry.header().entry_type().is_file() {
                let mut text = String::new();
                entry.read_to_string(&mut text)?;
                files.insert(format!("/{}", entry.path()?.display()), text);
            }
        }
        Ok(files)
    };
    // A store of Java, which has it in another form.
    fs::write(at("/etc/ssl/certs/cacerts"), b"..the gateway..")?;
    let own = ("/etc/own.pem".to_owned(), others.clone());
    assert_eq!(files(&record)?, BTreeMap::from([own.clone()]));

    // The image's tool makes the bundle anew, with a root that the program added.
    let more = encoding::pem("CERTIFICATE", b"a root of the program's own");
    fs::write(at(IMAGE_BUNDLE), format!("{others}{certificate}{more}"))?;
    assert_eq!(
        files(&record)?,
        BTreeMap::from([own, (IMAGE_BUNDLE.to_owned(), format!("{others}{more}"))])
    );
    Ok(())
}
