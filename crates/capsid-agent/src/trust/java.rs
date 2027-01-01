use std::collections::BTreeMap;

use capsid_guest::{Error, Result};

use crate::identity::ApplicationRoot;

const OPTIONS: &str = "JAVA_TOOL_OPTIONS";

const STORE_PROPERTY: &str = "javax.net.ssl.trustStore";

const MAGIC: u32 = 0xfeed_feed;

const VERSION: u32 = 2;

const TRUSTED_CERTIFICATE: u32 = 2;

const TYPE: &str = "X.509";

// Java checks the digest that ends a store only for a program that gives it the
// store's password, which this one doesn't have.
const NO_DIGEST: [u8; 20] = [0; 20];

pub(crate) fn is_installed(root: &ApplicationRoot, env: &BTreeMap<String, String>) -> bool {
    let home = env.get("JAVA_HOME").map(|home| format!("{home}/bin"));
    let path = env.get("PATH").map_or_default(String::as_str);
    home.as_deref()
        .into_iter()
        .chain(path.split(':'))
        .filter(|directory| directory.starts_with('/'))
        .any(|directory| root.exists(&format!("{directory}/java")))
}

pub(crate) fn has_store(env: &BTreeMap<String, String>) -> bool {
    env.get(OPTIONS)
        .is_some_and(|options| options.contains(STORE_PROPERTY))
}

pub(crate) fn use_store(env: &mut BTreeMap<String, String>, path: &str) {
    let options = env.entry(OPTIONS.to_owned()).or_default();
    if !options.is_empty() {
        options.push(' ');
    }

    options.push_str("-D");
    options.push_str(STORE_PROPERTY);
    options.push('=');
    options.push_str(path);
}

// The certificates as a key store in Java's own format, the only one that Java
// reads without a password.
pub(crate) fn store(certificates: &[Vec<u8>]) -> Result<Vec<u8>> {
    let mut store = Vec::new();
    store.extend(MAGIC.to_be_bytes());
    store.extend(VERSION.to_be_bytes());
    store.extend(length(certificates.len())?);
    for (index, certificate) in certificates.iter().enumerate() {
        store.extend(TRUSTED_CERTIFICATE.to_be_bytes());
        text(&mut store, &index.to_string())?;
        // When the certificate joined the store.
        store.extend(0_u64.to_be_bytes());
        text(&mut store, TYPE)?;
        store.extend(length(certificate.len())?);
        store.extend(certificate);
    }

    store.extend(NO_DIGEST);
    Ok(store)
}

fn length(length: usize) -> Result<[u8; 4]> {
    u32::try_from(length)
        .map(u32::to_be_bytes)
        .map_err(|error| Error::invalid("a certificate is too long").with_source(error))
}

fn text(store: &mut Vec<u8>, text: &str) -> Result<()> {
    let length = u16::try_from(text.len())
        .map_err(|error| Error::invalid("a name is too long").with_source(error))?;
    store.extend(length.to_be_bytes());
    store.extend(text.as_bytes());
    Ok(())
}
