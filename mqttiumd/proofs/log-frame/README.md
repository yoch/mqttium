# `.mlog` journal framing (`mqttiumd-store-api::log_frame`)

`mqttiumd_store_api::log_frame` holds the pure `.mlog` write-ahead log
framing moved directly out of `mqttiumd-store-volatile::log` (nothing is
written twice): the 44-byte segment header (`encode_wal_header_with`,
`decode_wal_header_with`), constant-time footer-tag comparison
(`tags_equal`), frame finalization (`finish_frame_with`,
`stamp_frame_tag`), single-frame boundary validation (`read_frame_step`),
sector-straddling cut-write bounds (`cut_write_span`), and conflicting
footer scanning (`window_has_conflicting_footer`).

No `unsafe` and no stubs are used in this crate. Every harness executes the
production functions directly under Kani (CBMC) with explicit unwinding
bounds.

## What is assumed

The cryptographic and checksum primitives themselves are **assumed**, not
proved in SAT:

1. **CRC-32C collision resistance**: for the WAL header and frame-body
   harnesses, the `crc` callback returns the genuine checksum only on the
   exact unmutated header/body bytes and a distinct value on any altered
   byte sequence (in production, Castagnoli CRC-32C `log::crc32c`).
2. **96-bit keyed footer-tag unforgeability**: the `tag(offset, body_len)`
   callback returns a genuine tag only for `(offset, body_len)` pairs that
   were actually written, and a tag differing from the buffer bytes at any
   other `(offset, body_len)` (in production, HMAC-SHA-256 truncated to 96
   bits under the per-file 128-bit random secret in the WAL header). For
   the conflicting-footer harnesses (`F8a`, `F8b`), non-genuine `(offset,
   len)` pairs return completely unconstrained symbolic tags (strictly
   stronger: no tag output at other positions can suppress detection of the
   conflicting genuine footer).
3. `read_any_bytes_is_total_and_bounded` makes **neither** assumption: both
   `crc` and `tag` return completely unconstrained symbolic values.

## What is shown

- `tags_equal_is_exact` (`unwind(14)`): over all slice pairs of length
  0..=12, `tags_equal` returns `true` iff lengths and every byte match.
- `wal_header_accepts_unsealed_sealed_and_torn_seal` (`unwind(6)`): over
  arbitrary incarnation, base revision, and 16-byte footer key,
  `encode_wal_header_with` / `decode_wal_header_with` accept unsealed
  (`0x0001`), sealed (`0x0007`), and torn-seal mixes (either legal flag
  with either legal CRC) with exact field recovery.
- `wal_header_rejects_truncation_bad_fields_and_tamper` (`unwind(6)`):
  rejects every truncated (`< 44`) or overlong (`45`) slice as `Corrupt`;
  rejects every single-byte tamper (other than the 1-byte `0x01 -> 0x07`
  seal) with `Corrupt` (magic/flags/metadata/key/CRC) or
  `UnsupportedVersion` (version); and rejects foreign flags with
  non-matching CRC as `UnsupportedVersion(4)`.
- `read_any_bytes_is_total_and_bounded` (`unwind(36)`, no checksum/tag
  assumptions): over any 0..=34-byte tail and arbitrary symbolic `crc` and
  `tag`, `read_frame_step` terminates without panic, never allocates more
  bytes into `frame_buf` than the input holds, and returns `Whole` only
  when `2 <= body_len <= len - 28` and `total_frame == 28 + body_len <= len`.
- `valid_frame_roundtrips_with_trailing_bytes` (`unwind(14)`): a 4-byte
  body framed by `finish_frame_with` + `stamp_frame_tag` at arbitrary
  `pos in 44..=1_000_000` followed by 0..=4 arbitrary trailing bytes
  decodes back via `read_frame_step` with exact `total_frame == 32` and
  identical body bytes.
- `cut_frame_anywhere_is_never_whole` (`unwind(36)`): a 32-byte frame cut
  at any byte offset `0..32` (both EOF truncation and zero-filled
  preallocation tail) is never taken by `read_frame_step` for a whole frame
  of any length, and a 0-byte cut yields `Tail { clean: true }`.
- `tampered_frame_any_byte_is_never_whole` (`unwind(36)`): flipping any
  byte (`0..32`) of a 32-byte frame prevents `read_frame_step` from
  accepting it as `Whole`.
- `cut_write_span_straddling_sectors_is_exact` (`unwind(4)`): across every
  alignment relative to `SECTOR_BYTES = 512` (`pos in 508..=512`), every
  legal length `2..=MAX_FRAME_BYTES`, and every lost-sector subset,
  `cut_write_span` returns `(lost, end)` such that
  `(orig_len & !lost) == observed` and `pos + 28 + orig_len <= end`; with
  no lost sectors, `lost == 0` and out-of-range lengths return `None`.
- `conflicting_footer_catches_length_tamper` (`unwind(16)`): tampering any
  byte of a 30-byte frame's 4-byte length header against its intact footer
  without a matching `lost` sector mask makes
  `window_has_conflicting_footer` return `true`.
- `conflicting_footer_catches_committed_next_frame` (`unwind(44)`):
  tampering any byte (`0..30`) of a 30-byte frame followed by an intact
  committed 30-byte frame always makes `window_has_conflicting_footer`
  return `true` (so `is_cut_write` refuses to truncate the committed frame).

## What is not shown

- Actual cryptographic collision resistance of CRC-32C and HMAC-SHA-256
  (assumed above; CRC-32C check value and RFC 4231 HMAC-SHA-256 vectors are
  covered by unit tests in `mqttiumd-store-volatile`).
- Multi-chunk `std::fs::File` seek/read loops (`remaining_is_all_zero`,
  `last_nonzero_end`, sliding-window overlap across `65_536`-byte reads),
  inner record parsing (`replay_frame_body`), and segment rotation/rename
  (covered by `log_conformance`, `log_faults`, and `log_rotation` tests).

Each of the 11 mutants in `proof.toml` mutates one rule in `log_frame.rs`
and must make its aimed check fail.

~~~sh
python3 proofs/prove.py log-frame
~~~
