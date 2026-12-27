//! SHA-256 checksum helpers.
//!
//! Rules:
//! * Object checksum MUST be calculated after compression.
//! * Manifest checksum MUST be calculated after manifest serialization.
//! * Source progress MUST NOT be committed unless checksum verification
//!   succeeds.

use crate::errors::VtopError;
use crate::types::{ChecksumAlgorithm, PrefixDigest};
use sha2::{Digest, Sha256};
use std::path::Path;
use tokio::io::{AsyncRead, AsyncReadExt};

/// The buffer [`digest_reader`] starts with.
const FIRST_READ: usize = 64 << 10;
/// The buffer [`digest_reader`] goes on with once a read has filled the first.
const LARGE_READ: usize = 1 << 20;

/// Hash an asynchronous byte stream in bounded chunks and return both its
/// lowercase-hex digest and the number of bytes actually read.
///
/// Storage backends use this for read-back verification. Counting the stream
/// itself avoids treating a prior HEAD/stat as proof about bytes that may have
/// changed before the read began.
pub async fn digest_reader<R>(
    algo: ChecksumAlgorithm,
    mut reader: R,
) -> Result<Option<(String, u64)>, VtopError>
where
    R: AsyncRead + Unpin,
{
    enum Hasher {
        Sha256(Sha256),
        Blake3(Box<blake3::Hasher>),
    }

    let mut hasher = match algo {
        ChecksumAlgorithm::Sha256 => Hasher::Sha256(Sha256::new()),
        ChecksumAlgorithm::Blake3 => Hasher::Blake3(Box::new(blake3::Hasher::new())),
        ChecksumAlgorithm::None => return Ok(None),
    };
    let mut total = 0u64;
    // Most objects are small. A buffer of the large size for each of them can
    // make the allocator take memory from the kernel and give it back every
    // time.
    let mut buf = vec![0u8; FIRST_READ];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        total = total.checked_add(n as u64).ok_or_else(|| {
            VtopError::Other("content length overflow while computing checksum".into())
        })?;
        match &mut hasher {
            Hasher::Sha256(h) => h.update(&buf[..n]),
            Hasher::Blake3(h) => {
                h.update(&buf[..n]);
            }
        }
        if n == buf.len() && n < LARGE_READ {
            buf = vec![0u8; LARGE_READ];
        }
    }
    let hex = match hasher {
        Hasher::Sha256(h) => hex::encode(h.finalize()),
        Hasher::Blake3(h) => h.finalize().to_hex().to_string(),
    };
    Ok(Some((hex, total)))
}

/// Compute the lowercase hex SHA-256 of an in-memory byte slice.
pub fn sha256_bytes(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

/// The bytes of a SHA-256 in hex, in a third of the memory. `None` if it is not one.
pub fn sha256_from_hex(hex: &str) -> Option<[u8; 32]> {
    let mut digest = [0; 32];
    hex::decode_to_slice(hex, &mut digest).ok()?;
    Some(digest)
}

/// [`sha256_bytes`] of the first bytes of `data`, for each of `lens`, which go
/// up. Every byte is hashed once. Stops at a length `data` does not have.
pub fn sha256_of_prefixes(data: &[u8], lens: impl IntoIterator<Item = usize>) -> Vec<String> {
    let mut hasher = Sha256::new();
    let mut at = 0;
    let mut digests = Vec::new();
    for len in lens {
        let Some(next) = data.get(at..len) else {
            break;
        };
        hasher.update(next);
        at = len;
        digests.push(hex::encode(hasher.clone().finalize()));
    }
    digests
}

/// Compute the lowercase hex BLAKE3 of an in-memory byte slice.
pub fn blake3_bytes(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

/// Compute the lowercase hex BLAKE3 of a file, streaming in bounded chunks.
pub async fn blake3_file(path: &Path) -> Result<String, VtopError> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

/// Compute a file digest with the requested algorithm. Returns `Ok(None)` when
/// checksums are disabled ([`ChecksumAlgorithm::None`]).
pub async fn digest_file(
    algo: ChecksumAlgorithm,
    path: &Path,
) -> Result<Option<String>, VtopError> {
    if algo == ChecksumAlgorithm::None {
        return Ok(None);
    }
    let file = tokio::fs::File::open(path).await?;
    Ok(digest_reader(algo, file).await?.map(|(hex, _)| hex))
}

/// Compute an in-memory digest with the requested algorithm.
pub fn digest_bytes(algo: ChecksumAlgorithm, data: &[u8]) -> Option<String> {
    match algo {
        ChecksumAlgorithm::Sha256 => Some(sha256_bytes(data)),
        ChecksumAlgorithm::Blake3 => Some(blake3_bytes(data)),
        ChecksumAlgorithm::None => None,
    }
}

/// Compute the lowercase hex SHA-256 of a file, streaming it in bounded chunks
/// so that large objects never need to be fully resident in memory.
pub async fn sha256_file(path: &Path) -> Result<String, VtopError> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20]; // 1 MiB streaming window
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Verify that `path` hashes to `expected`. Returns an error on mismatch.
pub async fn verify_file(path: &Path, expected: &str, uri: &str) -> Result<(), VtopError> {
    let actual = sha256_file(path).await?;
    if actual.eq_ignore_ascii_case(expected) {
        Ok(())
    } else {
        Err(VtopError::ChecksumMismatch {
            uri: uri.to_string(),
            expected: expected.to_string(),
            actual,
        })
    }
}

/// The block [`PrefixChain`] chains its digest over (#748): 64 KiB. A restart
/// re-reads at most this much of a file to carry its chain on.
pub const PREFIX_BLOCK: u64 = 64 * 1024;

/// The chain value a [`PrefixChain`] starts from: the SHA-256 of a fixed
/// label, so the chain of no bytes is no value another digest here produces.
fn prefix_chain_start() -> [u8; 32] {
    let mut start = Sha256::new();
    start.update(b"vtop file prefix v1");
    array_of(start)
}

fn array_of(hasher: Sha256) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(hasher.finalize().as_ref());
    out
}

/// The running digest of every byte of a file from byte 0 (#748): what a file
/// marker records as its [`PrefixDigest`], and what proves that a copy of the
/// file (logrotate's `copytruncate` makes one, with a new inode) holds exactly
/// the bytes archived from it.
///
/// The bytes are hashed in blocks of [`PREFIX_BLOCK`], each chained to the
/// one before: `C(0)` is a fixed start, `C(i) = SHA-256(C(i-1) || block i)`,
/// and the digest at position `p`, with `n` whole blocks below it, is
/// `SHA-256(C(n) || bytes n*BLOCK..p || p as 8 big-endian bytes)`. A digest
/// is of one position only: two files have equal digests at `p` exactly when
/// their first `p` bytes are equal (barring a SHA-256 collision), whatever
/// they hold after it. The chain, unlike one SHA-256 over the whole prefix,
/// can be carried on from a recorded digest: `C(n)` is recorded with it, and
/// only the bytes after the last whole block are read again
/// ([`Self::resume`]).
#[derive(Clone)]
pub struct PrefixChain {
    /// How many bytes are hashed: the position the digest is of.
    pos: u64,
    /// `C(n)`, the chain value after the last whole block.
    chain: [u8; 32],
    /// SHA-256 fed `C(n)` and the bytes after the last whole block.
    open: Sha256,
}

impl std::fmt::Debug for PrefixChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrefixChain")
            .field("pos", &self.pos)
            .field("chain", &hex::encode(self.chain))
            .finish_non_exhaustive()
    }
}

impl Default for PrefixChain {
    fn default() -> Self {
        Self::at_block(0, prefix_chain_start())
    }
}

impl PrefixChain {
    /// The chain of no bytes: a file read from byte 0.
    pub fn new() -> Self {
        Self::default()
    }

    fn at_block(pos: u64, chain: [u8; 32]) -> Self {
        let mut open = Sha256::new();
        open.update(chain);
        Self { pos, chain, open }
    }

    /// How many bytes are hashed.
    pub fn pos(&self) -> u64 {
        self.pos
    }

    /// Hash the next bytes of the file, those from [`Self::pos`] on.
    pub fn update(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let room = PREFIX_BLOCK - self.pos % PREFIX_BLOCK;
            let take = usize::try_from(room).map_or(bytes.len(), |room| room.min(bytes.len()));
            self.open.update(&bytes[..take]);
            self.pos += take as u64;
            bytes = &bytes[take..];
            if self.pos.is_multiple_of(PREFIX_BLOCK) {
                let block = std::mem::replace(&mut self.open, Sha256::new());
                self.chain = array_of(block);
                self.open.update(self.chain);
            }
        }
    }

    /// The digest of the bytes hashed so far, at [`Self::pos`].
    pub fn digest(&self) -> PrefixDigest {
        let mut last = self.open.clone();
        last.update(self.pos.to_be_bytes());
        PrefixDigest {
            block: PREFIX_BLOCK,
            chain: hex::encode(self.chain),
            sha256: hex::encode(array_of(last)),
        }
    }

    /// Where a chain carried on at `pos` reads from: the start of the block
    /// `pos` is in, `pos` itself on a block boundary.
    pub fn block_start(pos: u64) -> u64 {
        pos - pos % PREFIX_BLOCK
    }

    /// Carry on the chain `digest` was recorded at `pos` with, from the bytes
    /// `tail` a file now holds from [`Self::block_start`] to `pos`. `None`
    /// unless they, after the recorded chain value, give the recorded digest:
    /// the file no longer holds what was hashed there, or `digest` is not one
    /// this build writes.
    pub fn resume(digest: &PrefixDigest, pos: u64, tail: &[u8]) -> Option<Self> {
        if !digest.is_plausible() || tail.len() as u64 != pos % PREFIX_BLOCK {
            return None;
        }
        let mut chain = [0u8; 32];
        hex::decode_to_slice(&digest.chain, &mut chain).ok()?;
        let mut resumed = Self::at_block(Self::block_start(pos), chain);
        resumed.update(tail);
        (resumed.digest() == *digest).then_some(resumed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn a_digest_in_hex_is_read_back_only_if_it_is_one() {
        let hex = sha256_bytes(b"abc");
        let digest = sha256_from_hex(&hex).unwrap();
        assert_eq!(digest, *Sha256::digest(b"abc"));
        assert_eq!(sha256_from_hex(&hex[2..]), None);
        assert_eq!(sha256_from_hex(&hex.replace('a', "x")), None);
    }

    #[test]
    fn the_digests_of_prefixes_are_those_of_the_bytes() {
        let bytes = b"one\ntwo\n";
        let want = [0, 3, 3, 8].map(|len| sha256_bytes(&bytes[..len]));
        assert_eq!(sha256_of_prefixes(bytes, [0, 3, 3, 8, 9]), want);
    }

    /// #748: a prefix digest by its definition, over the whole prefix at
    /// once: `C(0)` the label's hash, `C(i) = SHA-256(C(i-1) || block i)`,
    /// then `SHA-256(C(n) || the rest || length)`.
    fn prefix_by_definition(bytes: &[u8]) -> PrefixDigest {
        let block = PREFIX_BLOCK as usize;
        let mut chain = {
            let mut h = Sha256::new();
            h.update(b"vtop file prefix v1");
            array_of(h)
        };
        let whole = bytes.len() / block * block;
        for b in bytes[..whole].chunks(block) {
            let mut h = Sha256::new();
            h.update(chain);
            h.update(b);
            chain = array_of(h);
        }
        let mut last = Sha256::new();
        last.update(chain);
        last.update(&bytes[whole..]);
        last.update((bytes.len() as u64).to_be_bytes());
        PrefixDigest {
            block: PREFIX_BLOCK,
            chain: hex::encode(chain),
            sha256: hex::encode(array_of(last)),
        }
    }

    /// Bytes with no period that lines up with a block.
    fn prefix_bytes(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
            .collect()
    }

    #[test]
    fn a_prefix_digest_is_its_definition_however_the_bytes_arrive() {
        let block = PREFIX_BLOCK as usize;
        let bytes = prefix_bytes(3 * block + 1234);
        let checkpoints = [
            0,
            1,
            block - 1,
            block,
            block + 1,
            2 * block,
            2 * block + 4096,
            bytes.len(),
        ];
        for split in [1usize, 7, 4095, block - 1, block, block + 1, 1 << 20] {
            let mut chain = PrefixChain::new();
            let mut at = 0;
            for checkpoint in checkpoints {
                for piece in bytes[at..checkpoint].chunks(split) {
                    chain.update(piece);
                }
                at = checkpoint;
                assert_eq!(chain.pos(), at as u64);
                assert_eq!(
                    chain.digest(),
                    prefix_by_definition(&bytes[..at]),
                    "pieces of {split}, at {at}"
                );
            }
        }
    }

    #[test]
    fn a_chain_resumed_from_its_digest_carries_on_as_if_it_never_stopped() {
        let block = PREFIX_BLOCK as usize;
        let bytes = prefix_bytes(2 * block + 99);
        for pos in [0, 5, block - 1, block, block + 5, 2 * block] {
            let mut first = PrefixChain::new();
            first.update(&bytes[..pos]);
            let recorded = first.digest();
            let from = PrefixChain::block_start(pos as u64) as usize;
            let mut resumed = PrefixChain::resume(&recorded, pos as u64, &bytes[from..pos])
                .unwrap_or_else(|| panic!("resume at {pos} refused"));
            assert_eq!(resumed.pos(), pos as u64);
            resumed.update(&bytes[pos..]);
            assert_eq!(resumed.digest(), prefix_by_definition(&bytes), "at {pos}");
        }
    }

    #[test]
    fn a_resume_refuses_bytes_that_are_not_the_ones_hashed() {
        let bytes = prefix_bytes(PREFIX_BLOCK as usize + 300);
        let pos = bytes.len() as u64;
        let mut chain = PrefixChain::new();
        chain.update(&bytes);
        let recorded = chain.digest();
        let tail = &bytes[PREFIX_BLOCK as usize..];
        assert!(PrefixChain::resume(&recorded, pos, tail).is_some());
        let mut changed = tail.to_vec();
        changed[10] ^= 1;
        assert!(PrefixChain::resume(&recorded, pos, &changed).is_none());
        assert!(PrefixChain::resume(&recorded, pos, &tail[1..]).is_none());
        assert!(PrefixChain::resume(&recorded, pos + 1, tail).is_none());
        let mut other_block = recorded.clone();
        other_block.block = 4096;
        assert!(PrefixChain::resume(&other_block, pos, tail).is_none());
        let mut upper = recorded.clone();
        upper.chain = upper.chain.to_uppercase();
        assert!(PrefixChain::resume(&upper, pos, tail).is_none());
    }

    /// #748, the property the copy proof rests on: one byte changed anywhere
    /// below the end - in the first page, in the middle of a block, in the
    /// last byte - changes the digest, though the first and last pages are
    /// the same.
    #[test]
    fn one_byte_changed_anywhere_below_the_end_changes_the_digest() {
        let bytes = prefix_bytes(3 * PREFIX_BLOCK as usize + 10);
        let digest = |bytes: &[u8]| {
            let mut chain = PrefixChain::new();
            chain.update(bytes);
            chain.digest()
        };
        let original = digest(&bytes);
        for at in [0, 5000, PREFIX_BLOCK as usize + 20_000, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 0x80;
            assert_ne!(digest(&changed), original, "a change at {at}");
        }
        assert_ne!(
            digest(&bytes[..bytes.len() - 1]),
            original,
            "one byte shorter"
        );
    }

    #[test]
    fn known_vector() {
        // SHA-256 of the empty string.
        assert_eq!(
            sha256_bytes(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        // SHA-256 of "abc".
        assert_eq!(
            sha256_bytes(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[tokio::test]
    async fn file_matches_bytes() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"hello vtop").unwrap();
        f.flush().unwrap();
        let from_file = sha256_file(f.path()).await.unwrap();
        assert_eq!(from_file, sha256_bytes(b"hello vtop"));
    }

    #[tokio::test]
    async fn checksum_changes_when_object_changes() {
        let a = sha256_bytes(b"payload-A");
        let b = sha256_bytes(b"payload-B");
        assert_ne!(a, b);
    }

    #[test]
    fn blake3_known_vector() {
        // BLAKE3 of the empty input.
        assert_eq!(
            blake3_bytes(b""),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
        assert_ne!(blake3_bytes(b"abc"), sha256_bytes(b"abc"));
    }

    #[tokio::test]
    async fn digest_dispatch_and_disabled() {
        use crate::types::ChecksumAlgorithm::*;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"data").unwrap();
        f.flush().unwrap();
        assert_eq!(
            digest_file(Sha256, f.path()).await.unwrap(),
            Some(sha256_bytes(b"data"))
        );
        assert_eq!(
            digest_file(Blake3, f.path()).await.unwrap(),
            Some(blake3_bytes(b"data"))
        );
        assert_eq!(digest_file(None, f.path()).await.unwrap(), Option::None);
        assert_eq!(digest_bytes(None, b"x"), Option::None);
    }

    #[tokio::test]
    async fn digest_reader_counts_the_hashed_bytes() {
        use crate::types::ChecksumAlgorithm::*;
        let data = b"streamed content";
        let (sha, size) = digest_reader(Sha256, &data[..]).await.unwrap().unwrap();
        assert_eq!(sha, sha256_bytes(data));
        assert_eq!(size, data.len() as u64);

        let (b3, size) = digest_reader(Blake3, &data[..]).await.unwrap().unwrap();
        assert_eq!(b3, blake3_bytes(data));
        assert_eq!(size, data.len() as u64);
        assert!(digest_reader(None, &data[..]).await.unwrap().is_none());
    }

    /// Gives out `data` in reads of the sizes `reads`, over and over, and
    /// notes the largest buffer it was asked to fill.
    struct Reader<'a> {
        data: &'a [u8],
        reads: std::iter::Cycle<std::slice::Iter<'a, usize>>,
        offered: usize,
    }

    impl AsyncRead for Reader<'_> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            self.offered = self.offered.max(buf.remaining());
            let most = *self.reads.next().unwrap();
            let data = self.data;
            let (now, rest) = data.split_at(most.min(buf.remaining()).min(data.len()));
            buf.put_slice(now);
            self.data = rest;
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// The digest and the count are those of the whole stream at every length
    /// around the sizes of the two buffers, however the reads are cut, and the
    /// large buffer is taken only once a read has filled the first.
    #[tokio::test]
    async fn digest_reader_gives_the_same_digest_whatever_its_buffer() {
        use crate::types::ChecksumAlgorithm::*;
        // No two blocks alike, so that one lost, repeated or swapped shows.
        let data: Vec<u8> = (0..LARGE_READ + 2 * FIRST_READ)
            .map(|i| (i ^ (i >> 7) ^ (i >> 15)) as u8)
            .collect();
        let full: &[usize] = &[usize::MAX];
        let uneven: &[usize] = &[1, 4_095, 7, 60_001, 300, 2];
        // Short at first, then one that fills the first buffer, then short.
        let late: &[usize] = &[10, usize::MAX, 4_097, 100_003];
        for len in [
            0,
            1,
            FIRST_READ - 1,
            FIRST_READ,
            FIRST_READ + 1,
            LARGE_READ - 1,
            LARGE_READ,
            LARGE_READ + 1,
            LARGE_READ + FIRST_READ,
        ] {
            let data = &data[..len];
            for (reads, fills) in [
                (full, len >= FIRST_READ),
                (uneven, false),
                (late, len >= FIRST_READ + 10),
            ] {
                for (algo, expected) in [(Sha256, sha256_bytes(data)), (Blake3, blake3_bytes(data))]
                {
                    let mut reader = Reader {
                        data,
                        reads: reads.iter().cycle(),
                        offered: 0,
                    };
                    let got = digest_reader(algo, &mut reader).await.unwrap().unwrap();
                    let case = format!("{algo:?}, {len} bytes, reads of {reads:?}");
                    assert_eq!(got, (expected, len as u64), "{case}");
                    let largest = if fills { LARGE_READ } else { FIRST_READ };
                    assert_eq!(reader.offered, largest, "{case}");
                }
            }
        }
    }

    #[tokio::test]
    async fn disabled_digest_does_not_touch_the_path() {
        use crate::types::ChecksumAlgorithm::None;
        let missing = std::path::Path::new("/definitely/not/a/vtop/file");
        assert_eq!(digest_file(None, missing).await.unwrap(), Option::None);
    }

    #[tokio::test]
    async fn verify_detects_mismatch() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(b"data").unwrap();
        f.flush().unwrap();
        let err = verify_file(f.path(), &sha256_bytes(b"other"), "s3://x/y")
            .await
            .unwrap_err();
        assert!(matches!(err, VtopError::ChecksumMismatch { .. }));
    }
}
