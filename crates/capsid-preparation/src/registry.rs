use std::{fs::File, io, path::PathBuf};

use capsid_core::units::KIB;
use capsid_error::{Error, Result};
use capsid_host::secret::Keyring;
use capsid_model::{ProjectId, RegistryReference};
use capsid_protocol::read_bounded;
use capsid_registry::{Credentials, RegistryOptions};
use capsid_store::ControllerStore;
use zeroize::Zeroizing;

const MAX_ROOT_CERTIFICATES: usize = 16;

const MAX_ROOT_CERTIFICATE_BYTES: u64 = 64 * KIB;

pub fn registry_options(
    insecure_registries: Vec<String>,
    root_certificates: &[PathBuf],
) -> Result<RegistryOptions> {
    if root_certificates.len() > MAX_ROOT_CERTIFICATES {
        return Err(Error::invalid(format!(
            "at most {MAX_ROOT_CERTIFICATES} registry CA files are allowed"
        )));
    }

    let root_certificates = root_certificates
        .iter()
        .map(|path| read_bounded(File::open(path)?, MAX_ROOT_CERTIFICATE_BYTES))
        .collect::<io::Result<_>>()?;
    Ok(RegistryOptions {
        insecure_registries: insecure_registries.into_iter().collect(),
        root_certificates,
        ..RegistryOptions::default()
    })
}

pub fn registry_login(
    store: &ControllerStore,
    keyring: &Keyring,
    project: ProjectId,
    reference: &RegistryReference,
) -> Result<Option<Credentials>> {
    Ok(store
        .resolve_registry_login(keyring, project, reference.registry())?
        .map(|(username, password)| Credentials {
            username,
            password: Zeroizing::new(password.expose().to_vec()),
        }))
}
