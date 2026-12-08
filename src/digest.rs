//! Lowercase hexadecimal rendering of SHA-256 digests.
//!
//! Persisted identities (fingerprints, request digests, page tokens) are
//! compared as strings, so every caller must render bytes identically.

use sha2::{Digest, Sha256};

/// Encode bytes as lowercase hexadecimal without a separator or prefix.
pub(crate) fn hex(bytes: impl AsRef<[u8]>) -> String {
    use std::fmt::Write;

    let bytes = bytes.as_ref();
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // Writing to a String is infallible.
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

/// Return the lowercase hexadecimal SHA-256 digest of `data`.
pub(crate) fn sha256_hex(data: impl AsRef<[u8]>) -> String {
    hex(Sha256::digest(data))
}

/// Return the algorithm-qualified identity `sha256:<hex>` of `data`.
pub(crate) fn sha256_id(data: impl AsRef<[u8]>) -> String {
    format!("sha256:{}", sha256_hex(data))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_of_empty_input_is_empty() {
        assert_eq!(hex([]), "");
    }

    #[test]
    fn hex_pads_each_byte_to_two_lowercase_digits() {
        assert_eq!(hex([0x00, 0x0a, 0xab, 0xff]), "000aabff");
    }

    #[test]
    fn sha256_hex_matches_known_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn sha256_id_prefixes_the_hex_digest_with_the_algorithm() {
        assert_eq!(
            sha256_id("abc"),
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn incremental_digest_renders_like_one_shot_digest() {
        let mut hasher = Sha256::new();
        hasher.update(b"a");
        hasher.update(b"bc");
        assert_eq!(hex(hasher.finalize()), sha256_hex("abc"));
    }
}
