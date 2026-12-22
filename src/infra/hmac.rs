use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

pub fn sign_hmac_sha256(secret: &[u8], payload: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret).expect("HMAC-SHA256 accepts keys of any length");
    mac.update(payload);
    hex::encode(mac.finalize().into_bytes())
}

pub fn verify_hmac_sha256(secret: &[u8], payload: &[u8], signature_hex: &str) -> bool {
    let Ok(provided) = hex::decode(signature_hex.trim()) else {
        return false;
    };

    let mut mac =
        HmacSha256::new_from_slice(secret).expect("HMAC-SHA256 accepts keys of any length");
    mac.update(payload);
    let expected = mac.finalize().into_bytes();

    if provided.len() != expected.len() {
        return false;
    }

    bool::from(expected.as_slice().ct_eq(provided.as_slice()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_signature_passes_verification() {
        let secret = b"test-secret-key";
        let payload =
            br#"{"order_id":"11111111-1111-1111-1111-111111111111","event":"PAID","amount":50000}"#;
        let sig = sign_hmac_sha256(secret, payload);
        assert!(verify_hmac_sha256(secret, payload, &sig));
    }

    #[test]
    fn tampered_payload_or_wrong_secret_fails() {
        let secret = b"test-secret-key";
        let payload = br#"{"event":"PAID","amount":50000}"#;
        let sig = sign_hmac_sha256(secret, payload);

        assert!(!verify_hmac_sha256(
            secret,
            br#"{"event":"PAID","amount":1}"#,
            &sig
        ));
        assert!(!verify_hmac_sha256(b"other-secret", payload, &sig));
        assert!(!verify_hmac_sha256(secret, payload, "not-valid-hex"));
        assert!(!verify_hmac_sha256(secret, payload, "abcd"));
    }
}
