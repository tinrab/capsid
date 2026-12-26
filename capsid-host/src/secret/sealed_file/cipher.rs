use std::io;

use aws_lc_rs::{
    aead::{AES_256_GCM_SIV, Aad, LessSafeKey, Nonce, UnboundKey},
    hmac::{self, HMAC_SHA256},
};
use capsid_core::len_u64;
use zeroize::Zeroizing;
use zstd::{
    bulk::{Compressor, Decompressor},
    zstd_safe::compress_bound,
};

use super::layout::{BLOCK_BYTES, Entry, piece_digest};
use crate::{
    conversion::{to_u32, to_usize},
    error::{Error, Result},
    secret::{NONCE_BYTES, SealingKey, expand},
};

// The fastest of zstd's usual levels; the next ones save little more.
const COMPRESSION_LEVEL: i32 = 1;

const CIPHER_INFO: &[u8] = b"capsid sealed file pieces";

const NONCE_INFO: &[u8] = b"capsid sealed file nonces";

// The key of a sealed file's pieces. A file that is made from an earlier one has
// the same key, so the pieces that didn't change stay as they are.
pub(crate) struct PieceKey {
    secret: SealingKey,

    cipher: LessSafeKey,

    nonces: hmac::Key,
}

impl PieceKey {
    pub(crate) fn random() -> Result<Self> {
        Self::from_secret(SealingKey::random()?)
    }

    pub(crate) fn from_secret(secret: SealingKey) -> Result<Self> {
        let cipher = expand::<32>(&secret, CIPHER_INFO)?;
        let nonces = expand::<32>(&secret, NONCE_INFO)?;
        Ok(Self {
            cipher: LessSafeKey::new(UnboundKey::new(&AES_256_GCM_SIV, cipher.as_ref())?),
            nonces: hmac::Key::new(HMAC_SHA256, nonces.as_ref()),
            secret,
        })
    }

    pub(crate) fn secret(&self) -> &SealingKey {
        &self.secret
    }

    // The nonce of piece `index` with the content `plain`. The same content at the
    // same place always has the same one, which tells what changed without the
    // earlier plaintext. AES-GCM-SIV lets nonces repeat.
    pub(crate) fn nonce(&self, index: u64, plain: &[u8]) -> [u8; NONCE_BYTES] {
        let mut context = hmac::Context::with_key(&self.nonces);
        context.update(&index.to_be_bytes());
        context.update(plain);
        let mut nonce = [0; NONCE_BYTES];
        nonce.copy_from_slice(&context.sign().as_ref()[..NONCE_BYTES]);
        nonce
    }

    // Opens what `sealed` holds of piece `index`, `size` bytes of plaintext.
    pub(crate) fn open(
        &self,
        index: u64,
        entry: &Entry,
        sealed: &[u8],
        size: u64,
    ) -> Result<Zeroizing<Vec<u8>>> {
        let mut opened = Zeroizing::new(vec![0; sealed.len()]);
        self.cipher
            .open_separate_gather(
                Nonce::assume_unique_for_key(entry.nonce),
                Aad::from(index.to_be_bytes()),
                sealed,
                &entry.tag,
                &mut opened,
            )
            .map_err(|error| {
                Error::corrupt("a piece of a sealed file does not open").with_source(error)
            })?;
        if len_u64(opened.len()) == size {
            return Ok(opened);
        }

        let mut plain = Zeroizing::new(vec![0; to_usize(size, "sealed piece")?]);
        let length = Decompressor::new()?.decompress_to_buffer(&opened, plain.as_mut_slice())?;
        if length != plain.len() {
            return Err(Error::corrupt("a piece of a sealed file is cut off"));
        }
        Ok(plain)
    }
}

// Seals pieces one after the other, in buffers of its own.
pub(crate) struct PieceSealer<'a> {
    key: &'a PieceKey,

    compressor: Compressor<'static>,

    buffer: Vec<u8>,
}

impl<'a> PieceSealer<'a> {
    pub(crate) fn create(key: &'a PieceKey) -> io::Result<Self> {
        Ok(Self {
            key,
            compressor: Compressor::new(COMPRESSION_LEVEL)?,
            buffer: Vec::new(),
        })
    }

    // What goes into the slot of piece `index` with the content `plain`, and its
    // entry in the table.
    pub(crate) fn seal(
        &mut self,
        index: u64,
        nonce: [u8; NONCE_BYTES],
        plain: &[u8],
    ) -> Result<(Entry, &[u8])> {
        self.buffer.clear();
        self.buffer.reserve(compress_bound(plain.len()));
        self.compressor
            .compress_to_buffer(plain, &mut self.buffer)?;
        // Less than a block saved would only cost time at the opening.
        if blocks(&self.buffer) >= blocks(plain) {
            self.buffer.clear();
            self.buffer.extend_from_slice(plain);
        }

        let tag = self.key.cipher.seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(index.to_be_bytes()),
            &mut self.buffer,
        )?;
        let mut entry = Entry {
            length: to_u32(self.buffer.len(), "sealed piece")?,
            nonce,
            digest: piece_digest(&self.buffer),
            ..Entry::default()
        };
        entry.tag.copy_from_slice(tag.as_ref());
        Ok((entry, &self.buffer))
    }
}

fn blocks(bytes: &[u8]) -> u64 {
    len_u64(bytes.len()).div_ceil(BLOCK_BYTES)
}
