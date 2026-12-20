//! Time-based one-time passwords (RFC 6238): 6 digits, 30-second steps, HMAC-SHA1.
//! Angel One shows its TOTP secret as a base32 string; this makes the same code its authenticator app shows.
use anyhow::{bail, Result};
use hmac::{Hmac, Mac};
use sha1::Sha1;

fn base32(secret: &str) -> Result<Vec<u8>> {
    let (mut bits, mut have, mut out) = (0u32, 0u32, Vec::new());
    for c in secret.chars().filter(|c| !c.is_whitespace() && *c != '-' && *c != '=') {
        let v = match c.to_ascii_uppercase() {
            c @ 'A'..='Z' => c as u32 - 'A' as u32,
            c @ '2'..='7' => c as u32 - '2' as u32 + 26,
            _ => bail!("TOTP secret has a character that is not base32 (use letters A-Z and digits 2-7)"),
        };
        bits = (bits << 5) | v;
        have += 5;
        if have >= 8 {
            have -= 8;
            out.push((bits >> have) as u8);
            bits &= (1 << have) - 1;
        }
    }
    if out.is_empty() { bail!("TOTP secret is empty"); }
    Ok(out)
}

/// The code for the 30-second step that contains `unix_seconds`.
pub fn code_at(secret: &str, unix_seconds: u64) -> Result<String> {
    let key = base32(secret)?;
    let mut mac = Hmac::<Sha1>::new_from_slice(&key).map_err(|e| anyhow::anyhow!("TOTP key: {e}"))?;
    mac.update(&(unix_seconds / 30).to_be_bytes());
    let h = mac.finalize().into_bytes();
    let o = (h[19] & 0x0f) as usize;
    let n = u32::from_be_bytes([h[o] & 0x7f, h[o + 1], h[o + 2], h[o + 3]]) % 1_000_000;
    Ok(format!("{n:06}"))
}

pub fn now(secret: &str) -> Result<String> {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
    code_at(secret, t)
}

#[cfg(test)]
mod tests {
    use super::*;

    // RFC 6238 Appendix B, SHA-1 secret "12345678901234567890" (base32 below); the RFC lists 8 digits, we keep the last 6.
    const SECRET: &str = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";

    #[test]
    fn matches_rfc_6238_vectors() {
        assert_eq!(code_at(SECRET, 59).unwrap(), "287082");
        assert_eq!(code_at(SECRET, 1111111109).unwrap(), "081804");
        assert_eq!(code_at(SECRET, 1234567890).unwrap(), "005924");
        assert_eq!(code_at(SECRET, 2000000000).unwrap(), "279037");
    }

    #[test]
    fn ignores_spaces_case_and_rejects_junk() {
        assert_eq!(code_at("gezd gnbv gy3t qojq gezd gnbv gy3t qojq", 59).unwrap(), "287082");
        assert!(code_at("not base32 !", 59).is_err());
        assert!(code_at("", 59).is_err());
    }
}
