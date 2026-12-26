# Multipart session fixture

`multipart-session-v0.8.0.json` is a session file that a build of the
**v0.8.0 tag** (commit `6669b3b8d7cc`) left behind, committed as written.

It is not output of a published binary. A published `vtopctl` leaves a
session behind only when a multipart upload to a store is interrupted, which
no fixture workflow does, so the file came from that tag's own code: its
`upload_resumable` with its mock backend, stopped after the first part
(`with_multipart_fail_after_parts(1)`). The input was a 3000-byte file whose
byte `i` is `5 ^ (i % 251)`, read from `/out/fixture.raw` and sent to
`s3://bucket/fixture.raw` in 1000-byte parts, one at a time, under a BLAKE3
fence of generation 1 and epoch 1.

| | |
|---|---|
| Tag | `v0.8.0` |
| SHA-256 | `bb478aa0a60c2994202cef006faff1f68e3d55aeec43ee3c79df07b14cde3e3a` |

`a_session_written_by_v0_8_0_resumes` in `crates/vtop-upload/src/multipart.rs`
resumes it, reuses its part and sends only the missing ones. The file also
seeds the `session_files` fuzz target.
