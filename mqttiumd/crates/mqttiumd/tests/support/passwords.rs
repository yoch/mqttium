//! The lines of a password file.

use mqttiumd::auth::passwd::pbkdf2_sha512;

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// A `$7$` line as `mosquitto_passwd` writes it; `salt` varies the line of
/// one password.
pub fn passwd_line(user: &str, password: &str, salt: u8) -> String {
    let salt: Vec<u8> = (0..64u8)
        .map(|i| i.wrapping_mul(7).wrapping_add(salt))
        .collect();
    let digest = pbkdf2_sha512(password.as_bytes(), &salt, 1_000);
    format!("{user}:$7$1000${}${}", base64(&salt), base64(&digest[..]))
}
