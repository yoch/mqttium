//! The users and password hashes of a `password_file`.
//!
//! The file is the one `mosquitto_passwd` writes: one `user:hash` line per
//! user, where the hash is `$7$iterations$salt$digest` (PBKDF2-HMAC-SHA512,
//! the default) or `$6$salt$digest` (one SHA-512 of the password then the
//! salt), salt and digest in standard base64. It is read as Mosquitto 2.1.4
//! reads it: a line that starts with `#` or holds no `:` is ignored; the
//! fields are the first two `:`-separated non-empty tokens, blanks trimmed;
//! any other line Mosquitto cannot decode (an unknown or malformed hash, a
//! salt other than 12 or 64 bytes, a user defined twice, a user without a
//! hash) refuses the whole file, named by its line number and never by its
//! content. Two refusals are this broker's own: an `$argon2id$` hash, which
//! it cannot check (as the installed Mosquitto build, which lacks argon2),
//! and an iteration count above the ceiling a single CONNECT may cost.
//!
//! Checking a password costs the same work whether the user exists or not:
//! an unknown user is hashed against a stand-in at the costliest iteration
//! count of the file, so the time of a refusal does not tell which users
//! exist. Every buffer derived from a password is wiped when dropped.

use std::collections::HashMap;
use std::fmt;
use std::hint::black_box;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha512};
use zeroize::{Zeroize, Zeroizing};

/// The largest iteration count a `$7$` line may hold: the largest count
/// whose single hash takes at most 250 ms on the target board. Measured
/// there in release (`examples/pbkdf2_cost.rs`, least of five): 0.803 us per
/// iteration, so 20,000 iterations (the `mosquitto_passwd` default) take
/// 16.0 ms, 200,000 take 160.6 ms, 300,000 about 241 ms and 400,000 321 ms.
pub const MAX_ITERATIONS: u32 = 300_000;

/// The length of a SHA-512 digest, and of every stored hash.
const DIGEST_LEN: usize = 64;
/// The two salt lengths Mosquitto reads: `mosquitto_passwd` 2.1 writes 64
/// bytes, earlier versions 12.
const SALT_LENGTHS: [usize; 2] = [12, 64];
/// The stand-in's salt length: what `mosquitto_passwd` writes.
const STAND_IN_SALT: usize = 64;
/// SHA-512's block length, the HMAC key block.
const BLOCK_LEN: usize = 128;
/// The longest user name MQTT can carry.
const MAX_USER_LEN: usize = 65_535;

/// One user's stored hash.
#[derive(Clone)]
pub enum StoredHash {
    /// `$6$`: SHA-512 of the password followed by the salt.
    Sha512 {
        salt: Box<[u8]>,
        digest: [u8; DIGEST_LEN],
    },
    /// `$7$`: PBKDF2-HMAC-SHA512, one 64-byte block.
    Pbkdf2 {
        iterations: u32,
        salt: Box<[u8]>,
        digest: [u8; DIGEST_LEN],
    },
}

impl StoredHash {
    /// The iteration count one check costs (1 for `$6$`).
    #[must_use]
    pub fn iterations(&self) -> u32 {
        match self {
            Self::Sha512 { .. } => 1,
            Self::Pbkdf2 { iterations, .. } => *iterations,
        }
    }

    /// Whether `password` hashes to this entry. The comparison takes the
    /// same time wherever the digests differ.
    #[must_use]
    pub fn verify(&self, password: &[u8]) -> bool {
        self.verify_unless(password, &|_, _| false).unwrap_or(false)
    }

    /// `verify`, abandoned (`None`) once `stop` answers true: it is asked
    /// every `STOP_CHECK` iterations, with those done and those to do in all,
    /// so a check whose connection has gone, or that is too slow, stops
    /// costing.
    #[must_use]
    pub fn verify_unless(&self, password: &[u8], stop: &dyn Fn(u32, u32) -> bool) -> Option<bool> {
        let (computed, expected) = match self {
            Self::Sha512 { salt, digest } => {
                let mut hash = Sha512::new();
                hash.update(password);
                hash.update(&salt[..]);
                (wiped_output(hash), digest)
            }
            Self::Pbkdf2 {
                iterations,
                salt,
                digest,
            } => (
                pbkdf2_sha512_unless(password, salt, *iterations, stop)?,
                digest,
            ),
        };
        Some(constant_time_eq(&computed, expected))
    }

    /// Whether two entries are the same line's hash (kind, count, salt and
    /// digest).
    fn same_entry(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Sha512 { salt, digest }, Self::Sha512 { salt: s, digest: d }) => {
                salt == s && digest == d
            }
            (
                Self::Pbkdf2 {
                    iterations,
                    salt,
                    digest,
                },
                Self::Pbkdf2 {
                    iterations: i,
                    salt: s,
                    digest: d,
                },
            ) => iterations == i && salt == s && digest == d,
            _ => false,
        }
    }
}

impl fmt::Debug for StoredHash {
    // The digest and salt never reach a log.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sha512 { .. } => f.write_str("StoredHash::Sha512"),
            Self::Pbkdf2 { iterations, .. } => write!(f, "StoredHash::Pbkdf2({iterations})"),
        }
    }
}

impl Drop for StoredHash {
    fn drop(&mut self) {
        match self {
            Self::Sha512 { salt, digest } | Self::Pbkdf2 { salt, digest, .. } => {
                salt.zeroize();
                digest.zeroize();
            }
        }
    }
}

/// A line that refuses the whole file. The message names the line by its
/// number and the reason, never by its content.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileRefusal {
    /// `$argon2id$`: not supported by this broker.
    Argon2id { line: usize },
    /// A `$7$` count above the ceiling.
    OverCeiling {
        line: usize,
        iterations: u32,
        ceiling: u32,
    },
    /// A line Mosquitto cannot decode either.
    Malformed { line: usize, reason: &'static str },
}

impl FileRefusal {
    /// The line refused.
    #[must_use]
    pub fn line(&self) -> usize {
        match self {
            Self::Argon2id { line }
            | Self::OverCeiling { line, .. }
            | Self::Malformed { line, .. } => *line,
        }
    }
}

impl fmt::Display for FileRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Argon2id { line } => write!(
                f,
                "line {line}: argon2id hashes are not supported; write this user with `mosquitto_passwd -H sha512-pbkdf2`"
            ),
            Self::OverCeiling {
                line,
                iterations,
                ceiling,
            } => write!(
                f,
                "line {line}: {iterations} iterations is above the ceiling of {ceiling} a single CONNECT check may cost"
            ),
            Self::Malformed { line, reason } => write!(f, "line {line}: {reason}"),
        }
    }
}

/// The users of one password file, ready to check.
pub struct PasswordFile {
    users: HashMap<Box<str>, StoredHash>,
    /// The hash an unknown user is checked against: the file's costliest
    /// kind and count, so a refusal costs what a known user's check costs.
    stand_in: StoredHash,
}

impl fmt::Debug for PasswordFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PasswordFile")
            .field("users", &self.users.len())
            .field("max_iterations", &self.max_iterations())
            .finish()
    }
}

impl PasswordFile {
    /// Reads the text of a password file. `ceiling` is the largest `$7$`
    /// count accepted.
    ///
    /// # Errors
    /// The first line that refuses the whole file.
    pub fn parse(text: &[u8], ceiling: u32) -> Result<Self, FileRefusal> {
        let mut users: HashMap<Box<str>, StoredHash> = HashMap::new();
        for (index, raw) in text.split(|b| *b == b'\n').enumerate() {
            let line = index + 1;
            let Some((user, hash)) = parse_line(raw, line, ceiling)? else {
                continue;
            };
            // A user name that is not UTF-8 is read, as Mosquitto reads it,
            // but no CONNECT can present it (MQTT-3.1.3-11).
            let Ok(user) = std::str::from_utf8(user) else {
                continue;
            };
            if users.insert(user.into(), hash).is_some() {
                return Err(FileRefusal::Malformed {
                    line,
                    reason: "the user is already defined on an earlier line",
                });
            }
        }
        let stand_in = stand_in_for(users.values());
        Ok(Self { users, stand_in })
    }

    /// The number of users.
    #[must_use]
    pub fn len(&self) -> usize {
        self.users.len()
    }

    /// Whether the file names no user.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    /// Whether `user` has a line.
    #[must_use]
    pub fn contains(&self, user: &str) -> bool {
        self.users.contains_key(user)
    }

    /// The iteration count of the costliest check this file can ask for
    /// (1 when only `$6$` lines, or none).
    #[must_use]
    pub fn max_iterations(&self) -> u32 {
        self.stand_in.iterations()
    }

    /// Whether `password` is `user`'s. An unknown user costs the work of the
    /// costliest known one and is refused.
    #[must_use]
    pub fn check(&self, user: &str, password: &[u8]) -> bool {
        self.check_with(user, password, StoredHash::verify)
    }

    /// `check`, abandoned (`None`) once `stop` answers true.
    #[must_use]
    pub fn check_unless(
        &self,
        user: &str,
        password: &[u8],
        stop: &dyn Fn(u32, u32) -> bool,
    ) -> Option<bool> {
        let mut abandoned = false;
        let verdict = self.check_with(user, password, |hash, password| {
            hash.verify_unless(password, stop).unwrap_or_else(|| {
                abandoned = true;
                false
            })
        });
        (!abandoned).then_some(verdict)
    }

    /// `check` with the hash function given: the tests count the work.
    pub(crate) fn check_with(
        &self,
        user: &str,
        password: &[u8],
        verify: impl FnOnce(&StoredHash, &[u8]) -> bool,
    ) -> bool {
        match self.users.get(user) {
            Some(hash) => verify(hash, password),
            None => {
                black_box(verify(&self.stand_in, password));
                false
            }
        }
    }

    /// The user names that have a line here and none in `newer`: the users a
    /// reload removes. A changed hash is not a removal.
    #[must_use]
    pub fn removed_in(&self, newer: &Self) -> Vec<Box<str>> {
        self.users
            .keys()
            .filter(|name| !newer.users.contains_key(&***name))
            .cloned()
            .collect()
    }

    /// Whether `user` has the same line (kind, count, salt and digest) here
    /// and in `newer`. A user absent from either is not the same line.
    #[must_use]
    pub fn same_line(&self, newer: &Self, user: &str) -> bool {
        matches!(
            (self.users.get(user), newer.users.get(user)),
            (Some(old), Some(new)) if old.same_entry(new)
        )
    }

    /// The user names present in both whose stored hash differs (a new
    /// password, or the same one written again with a new salt).
    #[must_use]
    pub fn changed_in(&self, newer: &Self) -> Vec<Box<str>> {
        self.users
            .iter()
            .filter(|(name, hash)| {
                newer
                    .users
                    .get(&***name)
                    .is_some_and(|other| !hash.same_entry(other))
            })
            .map(|(name, _)| name.clone())
            .collect()
    }
}

/// The stand-in hash: the costliest entry's kind and count, with a salt and
/// digest no password reaches.
fn stand_in_for<'a>(hashes: impl Iterator<Item = &'a StoredHash>) -> StoredHash {
    let iterations = hashes.map(StoredHash::iterations).max().unwrap_or(1);
    if iterations > 1 {
        StoredHash::Pbkdf2 {
            iterations,
            salt: vec![0; STAND_IN_SALT].into(),
            digest: [0; DIGEST_LEN],
        }
    } else {
        StoredHash::Sha512 {
            salt: vec![0; STAND_IN_SALT].into(),
            digest: [0; DIGEST_LEN],
        }
    }
}

/// The user and hash of one line, `None` for a line Mosquitto ignores.
fn parse_line(
    raw: &[u8],
    line: usize,
    ceiling: u32,
) -> Result<Option<(&[u8], StoredHash)>, FileRefusal> {
    if raw.first() == Some(&b'#') || !raw.contains(&b':') {
        return Ok(None);
    }
    let malformed = |reason| FileRefusal::Malformed { line, reason };
    // As `strtok`: empty tokens are skipped, a third token is ignored.
    let mut tokens = raw.split(|b| *b == b':').filter(|t| !t.is_empty());
    let Some(user) = tokens.next() else {
        return Ok(None);
    };
    let user = user.trim_ascii();
    if user.is_empty() {
        return Err(malformed("empty user name"));
    }
    if user.len() > MAX_USER_LEN {
        return Err(malformed("user name longer than 65,535 bytes"));
    }
    let hash = tokens.next().map(<[u8]>::trim_ascii).unwrap_or_default();
    if hash.is_empty() {
        return Err(malformed("no password hash"));
    }
    if hash.starts_with(b"$argon2id$") {
        return Err(FileRefusal::Argon2id { line });
    }
    let stored = std::str::from_utf8(hash)
        .map_err(|_| malformed("the hash is not base64"))
        .and_then(|hash| parse_hash(hash).map_err(malformed))?;
    let iterations = stored.iterations();
    if iterations > ceiling {
        return Err(FileRefusal::OverCeiling {
            line,
            iterations,
            ceiling,
        });
    }
    Ok(Some((user, stored)))
}

fn parse_hash(hash: &str) -> Result<StoredHash, &'static str> {
    if let Some(rest) = hash.strip_prefix("$6$") {
        let (salt, digest) = rest
            .split_once('$')
            .ok_or("a `$6$` hash needs a salt and a digest")?;
        return Ok(StoredHash::Sha512 {
            salt: decode_salt(salt)?,
            digest: decode_exact(digest).ok_or("the digest is not 64 bytes of base64")?,
        });
    }
    if let Some(rest) = hash.strip_prefix("$7$") {
        let mut parts = rest.splitn(3, '$');
        let count = parts.next().unwrap_or("");
        let salt = parts
            .next()
            .ok_or("a `$7$` hash needs a count, a salt and a digest")?;
        let digest = parts
            .next()
            .ok_or("a `$7$` hash needs a count, a salt and a digest")?;
        let iterations =
            parse_count(count).ok_or("the iteration count is not a positive number")?;
        return Ok(StoredHash::Pbkdf2 {
            iterations,
            salt: decode_salt(salt)?,
            digest: decode_exact(digest).ok_or("the digest is not 64 bytes of base64")?,
        });
    }
    Err("unknown hash format (expected `$7$` or `$6$`)")
}

fn parse_count(text: &str) -> Option<u32> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse::<u32>().ok().filter(|n| *n >= 1)
}

fn decode_salt(text: &str) -> Result<Box<[u8]>, &'static str> {
    decode(text)
        .filter(|salt| SALT_LENGTHS.contains(&salt.len()))
        .map(Vec::into_boxed_slice)
        .ok_or("the salt is not 12 or 64 bytes of base64")
}

/// Standard base64 with padding, decoded into exactly `N` bytes.
fn decode_exact<const N: usize>(text: &str) -> Option<[u8; N]> {
    let bytes = decode(text)?;
    <[u8; N]>::try_from(bytes.as_slice()).ok()
}

/// Standard base64 with padding, in canonical form.
fn decode(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let quads = bytes.len() / 4;
    for (q, quad) in bytes.chunks_exact(4).enumerate() {
        let last = q + 1 == quads;
        let pad = quad.iter().rev().take_while(|b| **b == b'=').count();
        if pad > 2 || (pad > 0 && !last) {
            return None;
        }
        let mut acc: u32 = 0;
        for &b in &quad[..4 - pad] {
            acc = (acc << 6) | u32::from(sextet(b)?);
        }
        acc <<= 6 * pad;
        let take = 3 - pad;
        let decoded = acc.to_be_bytes();
        // Bits a padded quad does not carry must be zero (canonical form).
        if decoded[1 + take..].iter().any(|b| *b != 0) {
            return None;
        }
        out.extend_from_slice(&decoded[1..=take]);
    }
    Some(out)
}

fn sextet(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

/// Equal when every byte is equal; the time does not depend on where they
/// differ.
fn constant_time_eq(a: &[u8; DIGEST_LEN], b: &[u8; DIGEST_LEN]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    black_box(diff) == 0
}

/// The digest of `hash`, with the library's output buffer wiped.
fn wiped_output(hash: Sha512) -> Zeroizing<[u8; DIGEST_LEN]> {
    let mut output = hash.finalize();
    let mut out = Zeroizing::new([0u8; DIGEST_LEN]);
    out.copy_from_slice(&output);
    let bytes: &mut [u8] = &mut output;
    bytes.zeroize();
    out
}

/// How many iterations run between two questions to a check's `stop`.
const STOP_CHECK: u32 = 256;

/// PBKDF2-HMAC-SHA512 (RFC 8018), one 64-byte output block, as
/// `mosquitto_passwd` computes it.
#[must_use]
pub fn pbkdf2_sha512(password: &[u8], salt: &[u8], iterations: u32) -> Zeroizing<[u8; DIGEST_LEN]> {
    pbkdf2_sha512_unless(password, salt, iterations, &|_, _| false)
        .unwrap_or_else(|| Zeroizing::new([0; DIGEST_LEN]))
}

/// `pbkdf2_sha512`, abandoned (`None`) once `stop`, asked with the iterations
/// done and `iterations`, answers true.
#[must_use]
pub fn pbkdf2_sha512_unless(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    stop: &dyn Fn(u32, u32) -> bool,
) -> Option<Zeroizing<[u8; DIGEST_LEN]>> {
    let mut key = Zeroizing::new([0u8; BLOCK_LEN]);
    if password.len() > BLOCK_LEN {
        key[..DIGEST_LEN].copy_from_slice(&*wiped_output(Sha512::new_with_prefix(password)));
    } else {
        key[..password.len()].copy_from_slice(password);
    }
    let mut pad = Zeroizing::new([0u8; BLOCK_LEN]);
    for (p, k) in pad.iter_mut().zip(key.iter()) {
        *p = k ^ 0x36;
    }
    let inner = Sha512::new_with_prefix(&pad[..]);
    for (p, k) in pad.iter_mut().zip(key.iter()) {
        *p = k ^ 0x5c;
    }
    let outer = Sha512::new_with_prefix(&pad[..]);

    let mut first = inner.clone();
    first.update(salt);
    first.update(1u32.to_be_bytes());
    let mut u = hmac_finish(&outer, first);
    let mut t = u.clone();
    for round in 1..iterations {
        if round % STOP_CHECK == 0 && stop(round, iterations) {
            return None;
        }
        let mut next = inner.clone();
        next.update(&u[..]);
        u = hmac_finish(&outer, next);
        for (t, u) in t.iter_mut().zip(u.iter()) {
            *t ^= u;
        }
    }
    Some(t)
}

fn hmac_finish(outer: &Sha512, inner: Sha512) -> Zeroizing<[u8; DIGEST_LEN]> {
    let inner_digest = wiped_output(inner);
    let mut hash = outer.clone();
    hash.update(&inner_digest[..]);
    wiped_output(hash)
}

#[cfg(test)]
thread_local! {
    /// The cost of an iteration `calibrate` reports in the lib's tests
    /// (`None`: measured). A measure taken on a machine busy with other
    /// work can be many times the unloaded one, and the queue depth that
    /// follows from it a handful of jobs: the tests size their queue and
    /// their costly lines from this fixed cost instead, about an
    /// iteration's cost of the debug build on an unloaded Raspberry Pi 5.
    pub static CALIBRATION_IN_TESTS: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(Some(Duration::from_micros(20))) };
}

/// The time one PBKDF2 check costs per iteration on this machine, measured
/// by one hash at `iterations`.
#[must_use]
pub fn calibrate(iterations: u32) -> Duration {
    #[cfg(test)]
    if let Some(fixed) = CALIBRATION_IN_TESTS.with(std::cell::Cell::get) {
        return fixed;
    }
    let iterations = iterations.max(1);
    let started = Instant::now();
    black_box(pbkdf2_sha512(
        black_box(b"calibration"),
        &[0; STAND_IN_SALT],
        iterations,
    ));
    started.elapsed() / iterations
}

#[cfg(test)]
mod tests;
