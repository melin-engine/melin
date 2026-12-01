//! Signing keys as clients keep them, and the public-key forms a node's
//! `authorized_keys` file wants.
//!
//! Two on-disk forms are read: a raw 32-byte seed (the runtime's own
//! convention, e.g. `--replication-key`) and the PKCS#8 PEM that
//! `openssl genpkey -algorithm ed25519` writes. Nothing else — a key is
//! not the place for a lenient parser.

use std::path::Path;

use base64::Engine;
use ed25519_dalek::{SigningKey, VerifyingKey};

use crate::Error;

/// The DER prefix `openssl genpkey -algorithm ed25519` puts in front of the
/// 32-byte seed: a PKCS#8 v1 `PrivateKeyInfo` for the Ed25519 OID
/// (1.3.101.112) with the seed wrapped in a `CurvePrivateKey` OCTET
/// STRING. Ed25519 has no parameters, so the encoding is fixed and the
/// whole key is this prefix plus the seed — no ASN.1 parser needed.
const PKCS8_ED25519_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];

/// Load a signing key from a file holding either a raw 32-byte seed or
/// a PKCS#8 PEM.
pub fn load_signing_key(path: &Path) -> Result<SigningKey, Error> {
    let bytes = std::fs::read(path)
        .map_err(|e| Error::Key(format!("cannot read {}: {e}", path.display())))?;
    signing_key_from_bytes(&bytes).map_err(|e| match e {
        Error::Key(reason) => Error::Key(format!("{}: {reason}", path.display())),
        other => other,
    })
}

/// Parse a signing key from the bytes of either on-disk form.
pub fn signing_key_from_bytes(bytes: &[u8]) -> Result<SigningKey, Error> {
    if let Ok(seed) = <[u8; 32]>::try_from(bytes) {
        return Ok(SigningKey::from_bytes(&seed));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::Key("not a 32-byte seed, and not PEM text either".into()))?;
    let body: String = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("-----"))
        .collect();
    let der = base64::engine::general_purpose::STANDARD
        .decode(body)
        .map_err(|e| {
            Error::Key(format!(
                "not a 32-byte seed, and PEM body is not base64: {e}"
            ))
        })?;
    der.strip_prefix(&PKCS8_ED25519_PREFIX)
        .and_then(|seed| <[u8; 32]>::try_from(seed).ok())
        .map(|seed| SigningKey::from_bytes(&seed))
        .ok_or_else(|| Error::Key("PEM is not an unencrypted PKCS#8 Ed25519 private key".into()))
}

/// The public key as a node's `authorized_keys` file spells it: standard
/// base64 of the 32 raw bytes, the same string `openssl pkey -pubout
/// -outform DER | tail -c 32 | base64` prints.
pub fn public_key_base64(key: &VerifyingKey) -> String {
    base64::engine::general_purpose::STANDARD.encode(key.to_bytes())
}

/// One line of a node's `authorized_keys` file: `<role> <public key>
/// <comment>`. The role is one of the runtime's (`operator`,
/// `replication`) or one the application declares (the counter example's
/// `writer` and `reader`, say); the comment is free text without spaces,
/// for the operator's benefit.
pub fn authorized_keys_line(role: &str, key: &VerifyingKey, comment: &str) -> String {
    format!("{role} {} {comment}", public_key_base64(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As written by `openssl genpkey -algorithm ed25519`, with the seed
    /// and public key that `openssl pkey` reports for it.
    const OPENSSL_PEM: &str = "-----BEGIN PRIVATE KEY-----\n\
        MC4CAQAwBQYDK2VwBCIEIDclw/zwdZEQraidYISn+CjytFLopT9cneV0G7+MvdtR\n\
        -----END PRIVATE KEY-----\n";
    const OPENSSL_SEED: [u8; 32] = [
        0x37, 0x25, 0xc3, 0xfc, 0xf0, 0x75, 0x91, 0x10, 0xad, 0xa8, 0x9d, 0x60, 0x84, 0xa7, 0xf8,
        0x28, 0xf2, 0xb4, 0x52, 0xe8, 0xa5, 0x3f, 0x5c, 0x9d, 0xe5, 0x74, 0x1b, 0xbf, 0x8c, 0xbd,
        0xdb, 0x51,
    ];
    const OPENSSL_PUBKEY_B64: &str = "+tVsQuDHgy200knb+jTv5Zs6XAr4eV5crZS0j/578Ac=";

    #[test]
    fn a_pem_from_openssl_loads_as_the_key_openssl_derives() {
        let key = signing_key_from_bytes(OPENSSL_PEM.as_bytes()).unwrap();
        assert_eq!(key.to_bytes(), OPENSSL_SEED);
        assert_eq!(
            public_key_base64(&key.verifying_key()),
            OPENSSL_PUBKEY_B64,
            "the public key must match what the documented authorized_keys recipe produces"
        );
    }

    #[test]
    fn a_raw_seed_loads_as_is() {
        let seed = [0xAA; 32];
        assert_eq!(signing_key_from_bytes(&seed).unwrap().to_bytes(), seed);
    }

    #[test]
    fn other_key_material_is_refused() {
        assert!(signing_key_from_bytes(&[0u8; 31]).is_err(), "short seed");
        assert!(
            signing_key_from_bytes(&[0u8; 33]).is_err(),
            "long seed, not text"
        );
        assert!(
            signing_key_from_bytes(b"not a key at all").is_err(),
            "text, not base64"
        );
        // Valid base64 but not a PKCS#8 Ed25519 key.
        let rsa_ish = "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n";
        assert!(
            signing_key_from_bytes(rsa_ish.as_bytes()).is_err(),
            "wrong DER prefix"
        );
        // Right prefix, but the seed is one byte short.
        let short = base64::engine::general_purpose::STANDARD
            .encode([&PKCS8_ED25519_PREFIX[..], &[0u8; 31]].concat());
        assert!(
            signing_key_from_bytes(short.as_bytes()).is_err(),
            "truncated seed"
        );
    }

    #[test]
    fn a_file_is_named_in_its_error() {
        let err = load_signing_key(Path::new("/nonexistent/client.pem")).unwrap_err();
        assert!(err.to_string().contains("/nonexistent/client.pem"), "{err}");
    }

    /// Ed25519 signatures are deterministic (RFC 8032), so a client and a
    /// node built against different ed25519-dalek releases authenticate
    /// each other only while every release signs the same bytes. Pinned to
    /// RFC 8032 §7.1 TEST 2, which `openssl pkeyutl -sign -rawin`
    /// reproduces, so a dependency bump that changes them fails here
    /// rather than at a mixed-version cluster's handshake.
    #[test]
    fn signatures_are_rfc_8032s() {
        use ed25519_dalek::{Signature, Signer, Verifier};

        const SEED: [u8; 32] = [
            0x4c, 0xcd, 0x08, 0x9b, 0x28, 0xff, 0x96, 0xda, 0x9d, 0xb6, 0xc3, 0x46, 0xec, 0x11,
            0x4e, 0x0f, 0x5b, 0x8a, 0x31, 0x9f, 0x35, 0xab, 0xa6, 0x24, 0xda, 0x8c, 0xf6, 0xed,
            0x4f, 0xb8, 0xa6, 0xfb,
        ];
        const PUBLIC: [u8; 32] = [
            0x3d, 0x40, 0x17, 0xc3, 0xe8, 0x43, 0x89, 0x5a, 0x92, 0xb7, 0x0a, 0xa7, 0x4d, 0x1b,
            0x7e, 0xbc, 0x9c, 0x98, 0x2c, 0xcf, 0x2e, 0xc4, 0x96, 0x8c, 0xc0, 0xcd, 0x55, 0xf1,
            0x2a, 0xf4, 0x66, 0x0c,
        ];
        const MESSAGE: [u8; 1] = [0x72];
        const SIGNATURE: [u8; 64] = [
            0x92, 0xa0, 0x09, 0xa9, 0xf0, 0xd4, 0xca, 0xb8, 0x72, 0x0e, 0x82, 0x0b, 0x5f, 0x64,
            0x25, 0x40, 0xa2, 0xb2, 0x7b, 0x54, 0x16, 0x50, 0x3f, 0x8f, 0xb3, 0x76, 0x22, 0x23,
            0xeb, 0xdb, 0x69, 0xda, 0x08, 0x5a, 0xc1, 0xe4, 0x3e, 0x15, 0x99, 0x6e, 0x45, 0x8f,
            0x36, 0x13, 0xd0, 0xf1, 0x1d, 0x8c, 0x38, 0x7b, 0x2e, 0xae, 0xb4, 0x30, 0x2a, 0xee,
            0xb0, 0x0d, 0x29, 0x16, 0x12, 0xbb, 0x0c, 0x00,
        ];

        let key = signing_key_from_bytes(&SEED).unwrap();
        assert_eq!(key.verifying_key().to_bytes(), PUBLIC);
        assert_eq!(key.sign(&MESSAGE).to_bytes(), SIGNATURE);
        key.verifying_key()
            .verify(&MESSAGE, &Signature::from_bytes(&SIGNATURE))
            .unwrap();
    }

    #[test]
    fn an_authorized_keys_line_is_role_key_comment() {
        let key = SigningKey::from_bytes(&OPENSSL_SEED).verifying_key();
        assert_eq!(
            authorized_keys_line("writer", &key, "client-1"),
            format!("writer {OPENSSL_PUBKEY_B64} client-1")
        );
    }
}
