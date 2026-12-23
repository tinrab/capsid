use aws_lc_rs::signature::{ParsedPublicKey, VerificationAlgorithm};
use capsid_core::testing::Result;

use super::*;

fn scope(context: &[u8]) -> Scope<'_> {
    Scope {
        project: ProjectId::from_uuid(Uuid::from_u128(1)),
        key: KmsKeyId::from_uuid(Uuid::from_u128(2)),
        context,
    }
}

#[test]
fn test_a_ciphertext_opens_only_under_its_key_version_and_context() -> Result {
    let material = generate(KeyType::Aes256Gcm)?;
    let ciphertext = encrypt(&material, 3, &scope(b"order-7"), b"card")?;
    assert!(ciphertext.starts_with("capsid:v3:"));
    assert_eq!(version(&ciphertext)?, 3);
    assert_eq!(
        decrypt(&material, &scope(b"order-7"), &ciphertext)?.as_slice(),
        b"card"
    );

    assert!(decrypt(&material, &scope(b"order-8"), &ciphertext).is_err());
    let other = Scope {
        key: KmsKeyId::from_uuid(Uuid::from_u128(9)),
        ..scope(b"order-7")
    };
    assert!(decrypt(&material, &other, &ciphertext).is_err());
    let relabeled = ciphertext.replacen("capsid:v3:", "capsid:v4:", 1);
    assert!(decrypt(&material, &scope(b"order-7"), &relabeled).is_err());
    assert!(
        decrypt(
            &generate(KeyType::Aes256Gcm)?,
            &scope(b"order-7"),
            &ciphertext
        )
        .is_err()
    );

    let (_, mut body) = body(&ciphertext)?;
    if let Some(last) = body.last_mut() {
        *last ^= 1;
    }
    assert!(decrypt(&material, &scope(b"order-7"), &join(3, &body)).is_err());
    assert!(version("vault:v1:abc").is_err());
    assert!(version("capsid:v0:abc").is_err());
    assert!(version("capsid:v03:abc").is_err());
    assert!(version("capsid:v+3:abc").is_err());
    Ok(())
}

#[test]
fn test_signatures_verify_with_their_key_only() -> Result {
    for key_type in [KeyType::EcdsaP256, KeyType::Ed25519, KeyType::HmacSha256] {
        let material = generate(key_type)?;
        let signature = sign(key_type, &material, 1, b"payload")?;
        assert!(
            verify(key_type, &material, &signature, b"payload")?,
            "{key_type}"
        );
        assert!(
            !verify(key_type, &material, &signature, b"other")?,
            "{key_type}"
        );
        let stranger = generate(key_type)?;
        assert!(
            !verify(key_type, &stranger, &signature, b"payload")?,
            "{key_type}"
        );
    }
    assert!(sign(KeyType::Aes256Gcm, &generate(KeyType::Aes256Gcm)?, 1, b"x").is_err());
    Ok(())
}

#[test]
fn test_public_keys_are_pem_and_verify_signatures() -> Result {
    for key_type in [KeyType::EcdsaP256, KeyType::Ed25519] {
        let material = generate(key_type)?;
        let pem = public_key(key_type, &material)?;
        assert!(pem.starts_with("-----BEGIN PUBLIC KEY-----\n"));
        let encoded: String = pem
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .collect();
        let der = STANDARD.decode(encoded)?;
        let signature = sign(key_type, &material, 1, b"payload")?;
        let (_, raw) = body(&signature)?;
        let algorithm: &'static dyn VerificationAlgorithm = match key_type {
            KeyType::EcdsaP256 => &ECDSA_P256_SHA256_ASN1,
            _ => &ED25519,
        };
        let parsed = ParsedPublicKey::new(algorithm, &der)?;
        assert!(parsed.verify_sig(b"payload", &raw).is_ok(), "{key_type}");
    }
    assert!(public_key(KeyType::HmacSha256, &generate(KeyType::HmacSha256)?).is_err());
    Ok(())
}
