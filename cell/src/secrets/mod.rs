mod launch;

use std::{
    ffi::OsString,
    fmt,
    fs::File,
    io::{self, Read},
    os::{fd::OwnedFd, unix::fs::MetadataExt},
    path::Path,
};

use aws_lc_rs::aead::{AES_256_GCM, Aad, Nonce, RandomizedNonceKey};
pub use launch::{Bindings, LaunchEnvironment, validate_bindings};
pub(crate) use launch::{
    decode_launch_environment, encode_launch_environment, receive_launch_environment,
    send_launch_environment,
};
use uuid::Uuid;
use zeroize::Zeroizing;

pub use crate::domain::SecretReference as Reference;

pub(crate) const REQUEST_HEADER: &str = "x-cell-secret-request";
pub(crate) const EXPECTED_HEADER: &str = "x-cell-secret-expected";

pub fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        || !name.as_bytes()[0].is_ascii_alphanumeric()
    {
        return Err(invalid(
            "secret name must start with an ASCII letter or digit and contain at most 128 letters, digits, dots, dashes, or underscores",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    pub name: String,

    pub reference: Reference,
}

pub const MAX_SECRET_BYTES: usize = 64 * 1024;

const HEADER: &[u8; 8] = b"CELLSEC1";
const NONCE_BYTES: usize = 12;
const TAG_BYTES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    authority: Uuid,
    secret: Uuid,
    revision: u64,
}

impl Context {
    pub fn create(authority: Uuid, secret: Uuid, revision: u64) -> io::Result<Self> {
        if authority.is_nil() || secret.is_nil() || revision == 0 {
            return Err(invalid("invalid secret context"));
        }
        Ok(Self {
            authority,
            secret,
            revision,
        })
    }

    fn aad(self) -> [u8; 48] {
        let mut aad = [0; 48];
        aad[..8].copy_from_slice(HEADER);
        aad[8..24].copy_from_slice(self.authority.as_bytes());
        aad[24..40].copy_from_slice(self.secret.as_bytes());
        aad[40..].copy_from_slice(&self.revision.to_be_bytes());
        aad
    }
}

pub struct Value(Zeroizing<Vec<u8>>);

impl Value {
    pub fn read_from(reader: impl Read) -> io::Result<Self> {
        let mut bytes = Zeroizing::new(Vec::new());
        reader
            .take(MAX_SECRET_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(invalid("secret exceeds 64 KiB"));
        }
        Ok(Self(bytes))
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretValue([redacted])")
    }
}

pub struct HostKey(RandomizedNonceKey);

impl fmt::Debug for HostKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostKey([redacted])")
    }
}

impl HostKey {
    pub fn create(path: &Path) -> io::Result<()> {
        use std::io::Write;

        use rustix::fs::{AtFlags, Mode, OFlags, linkat, openat, unlinkat};
        let (directory, name) = key_parent(path)?;
        let temporary = format!(".cell-secret-key-{}.tmp", Uuid::new_v4());
        let mut file = File::from(openat(
            &directory,
            temporary.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::RUSR | Mode::WUSR,
        )?);
        let result = (|| {
            let mut bytes = Zeroizing::new([0; 32]);
            aws_lc_rs::rand::fill(bytes.as_mut())
                .map_err(|_| invalid("host key generation failed"))?;
            file.write_all(bytes.as_ref())?;
            file.sync_all()?;
            linkat(
                &directory,
                temporary.as_str(),
                &directory,
                &name,
                AtFlags::empty(),
            )?;
            unlinkat(&directory, temporary.as_str(), AtFlags::empty())?;
            File::from(directory.try_clone()?).sync_all()
        })();
        if result.is_err() {
            let _ = unlinkat(&directory, temporary.as_str(), AtFlags::empty());
        }
        result
    }

    pub fn load(path: &Path) -> io::Result<Self> {
        use rustix::fs::{Mode, OFlags, openat};
        let (directory, name) = key_parent(path)?;
        let uid = rustix::process::geteuid().as_raw();
        let mut file = File::from(openat(
            &directory,
            &name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.uid() != uid
            || metadata.mode() & 0o7077 != 0
            || metadata.nlink() != 1
            || metadata.len() != 32
        {
            return Err(invalid(
                "secret key must be a protected 32-byte regular file",
            ));
        }

        let mut bytes = Zeroizing::new([0; 32]);
        file.read_exact(bytes.as_mut())?;
        let mut extra = [0];
        if file.read(&mut extra)? != 0 {
            return Err(invalid("secret key changed while reading"));
        }
        Self::from_bytes(bytes.as_ref())
    }

    fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        RandomizedNonceKey::new(&AES_256_GCM, bytes)
            .map(Self)
            .map_err(|_| invalid("invalid secret encryption key"))
    }

    pub fn seal(&self, context: Context, plaintext: &[u8]) -> io::Result<Vec<u8>> {
        if plaintext.len() > MAX_SECRET_BYTES {
            return Err(invalid("secret exceeds 64 KiB"));
        }

        let mut ciphertext = Zeroizing::new(plaintext.to_vec());
        let nonce = self
            .0
            .seal_in_place_append_tag(Aad::from(context.aad()), &mut *ciphertext)
            .map_err(|_| invalid("secret encryption failed"))?;
        let mut envelope = Vec::with_capacity(HEADER.len() + NONCE_BYTES + ciphertext.len());
        envelope.extend_from_slice(HEADER);
        envelope.extend_from_slice(nonce.as_ref());
        envelope.extend_from_slice(&ciphertext);
        Ok(envelope)
    }

    pub fn open(&self, context: Context, envelope: &[u8]) -> io::Result<Value> {
        let overhead = HEADER.len() + NONCE_BYTES + TAG_BYTES;
        if !(overhead..=overhead + MAX_SECRET_BYTES).contains(&envelope.len())
            || &envelope[..HEADER.len()] != HEADER
        {
            return Err(invalid("invalid secret envelope"));
        }

        let nonce =
            Nonce::try_assume_unique_for_key(&envelope[HEADER.len()..HEADER.len() + NONCE_BYTES])
                .map_err(|_| invalid("invalid secret envelope"))?;
        let mut plaintext = Zeroizing::new(envelope[HEADER.len() + NONCE_BYTES..].to_vec());
        let length = self
            .0
            .open_in_place(nonce, Aad::from(context.aad()), &mut plaintext)
            .map_err(|_| invalid("secret authentication failed"))?
            .len();
        plaintext.truncate(length);
        Ok(Value(plaintext))
    }
}

fn key_parent(path: &Path) -> io::Result<(OwnedFd, OsString)> {
    use rustix::fs::{Mode, OFlags, open};
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| invalid("secret key needs an explicit parent directory"))?;
    let name = path
        .file_name()
        .ok_or_else(|| invalid("invalid secret key path"))?
        .to_owned();
    let directory = open(
        parent,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    let metadata = File::from(directory.try_clone()?).metadata()?;
    if metadata.uid() != rustix::process::geteuid().as_raw() || metadata.mode() & 0o022 != 0 {
        return Err(invalid("secret key directory is not protected"));
    }
    Ok((directory, name))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests;
