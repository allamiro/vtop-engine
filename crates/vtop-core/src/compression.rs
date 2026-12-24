//! Compression of sealed batches.
//!
//! Rules:
//! * Only SEALED batches may be compressed.
//! * Compression output is written to the engine `work_dir`.
//! * The compressed file is treated as immutable after checksum.
//! * Original record ordering is preserved (the batch serializes in order).
//! * Compression metadata is recorded in the manifest.

use crate::batch::TelemetryBatch;
use crate::errors::VtopError;
use crate::state_machine::BatchState;
use crate::types::CompressionType;
use flate2::write::GzEncoder;
use flate2::Compression as GzLevel;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufRead, BufWriter, Write};
use std::path::{Path, PathBuf};

/// The buffer an uncompressed object is written through. The default 8 KiB
/// `BufWriter` issued one `write(2)` per 8 KiB, and with several windows in
/// flight at once (#892) the system time per byte grew several-fold on
/// macOS/APFS. One MiB keeps that cost flat; the encoders buffer on their own.
pub const OBJECT_WRITE_BUFFER_BYTES: usize = 1 << 20;

/// Result of compressing a batch: the local object path and its byte size.
#[derive(Debug, Clone)]
pub struct CompressedObject {
    pub path: PathBuf,
    pub size_bytes: u64,
    /// Uncompressed payload size (bytes fed to the compressor).
    pub uncompressed_bytes: u64,
    pub compression: CompressionType,
    /// File-name component, e.g. `cef.gz` or `jsonl.zst` or `raw`.
    pub extension: String,
}

/// Compress a sealed batch into `work_dir`, returning the object descriptor.
///
/// The batch MUST be in [`BatchState::Sealed`]; compressing an unsealed batch
/// is rejected to preserve the state machine ordering.
pub fn compress_batch(
    batch: &TelemetryBatch,
    compression: CompressionType,
    level: i32,
    work_dir: &Path,
) -> Result<CompressedObject, VtopError> {
    if batch.state != BatchState::Sealed {
        return Err(VtopError::InvalidStateForOperation {
            expected: BatchState::Sealed,
            actual: batch.state,
        });
    }

    let format_ext = batch.format.extension();
    let extension = match compression {
        CompressionType::Gzip => format!("{format_ext}.gz"),
        CompressionType::Zstd => format!("{format_ext}.zst"),
        CompressionType::None => format_ext.to_string(),
    };

    std::fs::create_dir_all(work_dir)?;
    let path = work_dir.join(format!("{}.{}", batch.batch_id, extension));
    let result = (|| -> Result<u64, VtopError> {
        let file = File::create(&path)?;
        match compression {
            CompressionType::Gzip => {
                let mut encoder = GzEncoder::new(file, GzLevel::new(clamp_gzip_level(level)));
                let written = write_batch_payload(batch, &mut encoder)?;
                encoder
                    .finish()
                    .map_err(|e| VtopError::Compression(e.to_string()))?;
                Ok(written)
            }
            CompressionType::Zstd => {
                let mut encoder = zstd::Encoder::new(file, clamp_zstd_level(level))
                    .map_err(|e| VtopError::Compression(e.to_string()))?;
                let written = write_batch_payload(batch, &mut encoder)?;
                encoder
                    .finish()
                    .map_err(|e| VtopError::Compression(e.to_string()))?;
                Ok(written)
            }
            CompressionType::None => write_uncompressed(batch, file),
        }
    })();
    let uncompressed_bytes = match result {
        Ok(bytes) => bytes,
        Err(error) => {
            // A failed encoder must not leave a plausible-looking partial
            // object for a later operator or recovery scan to mistake as
            // complete.
            let _ = std::fs::remove_file(&path);
            return Err(error);
        }
    };
    let size_bytes = match std::fs::metadata(&path) {
        Ok(metadata) => metadata.len(),
        Err(error) => {
            let _ = std::fs::remove_file(&path);
            return Err(error.into());
        }
    };

    Ok(CompressedObject {
        path,
        size_bytes,
        uncompressed_bytes,
        compression,
        extension,
    })
}

/// An uncompressed batch written through [`OBJECT_WRITE_BUFFER_BYTES`] of
/// buffer, so the file sees MiB-sized writes rather than 8 KiB ones.
fn write_uncompressed<W: Write>(batch: &TelemetryBatch, inner: W) -> Result<u64, VtopError> {
    let mut writer = BufWriter::with_capacity(OBJECT_WRITE_BUFFER_BYTES, inner);
    let written = write_batch_payload(batch, &mut writer)?;
    writer.flush()?;
    Ok(written)
}

/// Stream a batch's exact wire framing into `writer` without first
/// materializing a second batch-sized payload buffer.
fn write_batch_payload<W: Write>(batch: &TelemetryBatch, writer: &mut W) -> Result<u64, VtopError> {
    let mut written = 0_u64;
    for record in &batch.records {
        written += write_record(record, batch.verbatim, writer)?;
    }
    Ok(written)
}

fn write_record<W: Write>(record: &[u8], verbatim: bool, writer: &mut W) -> Result<u64, VtopError> {
    let mut write = |bytes: &[u8]| {
        writer
            .write_all(bytes)
            .map_err(|e| VtopError::Compression(e.to_string()))
    };
    write(record)?;
    if verbatim || record.ends_with(b"\n") {
        return Ok(record.len() as u64);
    }
    write(b"\n")?;
    Ok(record.len() as u64 + 1)
}

/// Whether `range`, `len` bytes of complete lines read from a source, is what
/// the object with this `digest` was compressed from: compressed again as
/// [`compress_batch`] does, it gives the same bytes. The digest is SHA-256 or
/// BLAKE3, whichever the batch recorded.
///
/// Yes proves the bytes are the same. No does not prove they differ: another
/// codec, level or compressor version compresses the same bytes to others.
/// Takes a line at a time and writes no file.
pub fn compresses_to(
    range: impl BufRead,
    len: u64,
    compression: CompressionType,
    level: i32,
    digest: &str,
) -> Result<bool, VtopError> {
    let mut hashes = Hashes::default();
    let failed = |e: std::io::Error| VtopError::Compression(e.to_string());
    let read = match compression {
        CompressionType::Gzip => {
            let level = GzLevel::new(clamp_gzip_level(level));
            let mut encoder = GzEncoder::new(&mut hashes, level);
            let read = write_lines(range, &mut encoder)?;
            encoder.finish().map_err(failed)?;
            read
        }
        CompressionType::Zstd => {
            let mut encoder =
                zstd::Encoder::new(&mut hashes, clamp_zstd_level(level)).map_err(failed)?;
            let read = write_lines(range, &mut encoder)?;
            encoder.finish().map_err(failed)?;
            read
        }
        CompressionType::None => write_lines(range, &mut hashes)?,
    };
    Ok(read == len
        && (hex::encode(hashes.sha256.finalize()) == digest
            || hashes.blake3.finalize().to_hex().as_str() == digest))
}

/// Write each line of `range` as a batch's record is written, and give the
/// bytes read.
fn write_lines<W: Write>(mut range: impl BufRead, writer: &mut W) -> Result<u64, VtopError> {
    let (mut read, mut line) = (0, Vec::new());
    loop {
        line.clear();
        let n = range.read_until(b'\n', &mut line)?;
        if n == 0 {
            return Ok(read);
        }
        read += n as u64;
        if line.ends_with(b"\n") {
            line.pop();
        }
        write_record(&line, false, writer)?;
    }
}

#[derive(Default)]
struct Hashes {
    sha256: Sha256,
    blake3: blake3::Hasher,
}

impl Write for Hashes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.sha256.update(bytes);
        self.blake3.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn clamp_gzip_level(level: i32) -> u32 {
    level.clamp(0, 9) as u32
}

fn clamp_zstd_level(level: i32) -> i32 {
    level.clamp(1, 22)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ProgressMarker, SourceType, TelemetryFormat};

    fn sealed_batch(records: Vec<&[u8]>) -> TelemetryBatch {
        sealed_batch_framed(records, false)
    }

    fn sealed_batch_framed(records: Vec<&[u8]>, verbatim: bool) -> TelemetryBatch {
        let marker = ProgressMarker::File {
            path: "/x.log".into(),
            inode: None,
            start_byte: 0,
            end_byte: 10,
            file_size: 10,
            mtime: "now".into(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        TelemetryBatch {
            batch_id: "vtop-test".into(),
            tenant: "default".into(),
            source_type: SourceType::File,
            source_name: "/x.log".into(),
            format: TelemetryFormat::Raw,
            records: records.into_iter().map(|r| r.to_vec()).collect(),
            record_count: 0,
            first_timestamp: None,
            last_timestamp: None,
            progress_start: marker.clone(),
            progress_end: marker,
            created_at: "now".into(),
            sealed_at: Some("now".into()),
            state: BatchState::Sealed,
            verbatim,
        }
    }

    #[test]
    fn gzip_roundtrip_preserves_order() {
        let dir = tempfile::tempdir().unwrap();
        let batch = sealed_batch(vec![b"line-1", b"line-2", b"line-3"]);
        let obj = compress_batch(&batch, CompressionType::Gzip, 6, dir.path()).unwrap();
        assert!(obj.extension.ends_with(".gz"));

        let bytes = std::fs::read(&obj.path).unwrap();
        let mut decoder = flate2::read::GzDecoder::new(bytes.as_slice());
        let mut out = String::new();
        use std::io::Read;
        decoder.read_to_string(&mut out).unwrap();
        assert_eq!(out, "line-1\nline-2\nline-3\n");
        assert_eq!(obj.uncompressed_bytes, out.len() as u64);
    }

    /// #626 names an object by the digest of its bytes, so a replay finds the
    /// stored object only if compressing the same records again gives the
    /// same bytes: no timestamp, no randomness, nothing from the attempt (the
    /// batch id and creation time differ between the two batches here).
    #[test]
    fn the_same_records_compress_to_the_same_bytes() {
        let kinds = [
            CompressionType::Gzip,
            CompressionType::Zstd,
            CompressionType::None,
        ];
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let first = sealed_batch(vec![b"line-1", b"line-2"]);
        let mut second = sealed_batch(vec![b"line-1", b"line-2"]);
        second.batch_id = "vtop-another-attempt".into();
        second.created_at = "later".into();
        let compress = |batch: &TelemetryBatch, dir: &Path| -> Vec<Vec<u8>> {
            kinds
                .iter()
                .map(|&kind| {
                    let obj = compress_batch(batch, kind, 6, dir).unwrap();
                    std::fs::read(&obj.path).unwrap()
                })
                .collect()
        };
        let a = compress(&first, first_dir.path());
        // Past a whole second, so a header timestamp would differ.
        std::thread::sleep(std::time::Duration::from_millis(1_100));
        let b = compress(&second, second_dir.path());
        for ((kind, a), b) in kinds.iter().zip(&a).zip(&b) {
            assert_eq!(
                a, b,
                "{kind:?}: two compressions of the same records differ"
            );
        }
    }

    /// A range is recognised as what an object was made of by its digest, for
    /// each codec and either algorithm, and nothing else is: not other bytes,
    /// a shorter range, or another level.
    #[test]
    fn a_range_is_proven_by_the_digest_of_its_object() {
        use crate::checksum::{blake3_bytes, sha256_bytes};
        let dir = tempfile::tempdir().unwrap();
        let lines: Vec<String> = (0..500).map(|i| format!("line {i} {}", i * i)).collect();
        // An empty line and one that ends in a carriage return are records.
        let mut records: Vec<&[u8]> = lines.iter().map(|l| l.as_bytes()).collect();
        records.extend([b"".as_slice(), b"dos\r"]);
        let batch = sealed_batch(records);
        let range = batch.to_record_bytes();
        let len = range.len() as u64;
        let mut other = range.clone();
        other[10] ^= 1;
        for kind in [
            CompressionType::Gzip,
            CompressionType::Zstd,
            CompressionType::None,
        ] {
            let object = compress_batch(&batch, kind, 6, dir.path()).unwrap();
            let object = std::fs::read(object.path).unwrap();
            for digest in [sha256_bytes(&object), blake3_bytes(&object)] {
                let is =
                    |range: &[u8], level| compresses_to(range, len, kind, level, &digest).unwrap();
                assert!(is(&range, 6), "{kind:?}");
                assert!(!is(&other, 6), "{kind:?}: other bytes");
                assert!(!is(&range[..range.len() - 5], 6), "{kind:?}: shorter");
                assert_eq!(is(&range, 1), kind == CompressionType::None, "{kind:?}");
            }
        }
    }

    #[test]
    fn zstd_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let batch = sealed_batch(vec![b"a", b"b"]);
        let obj = compress_batch(&batch, CompressionType::Zstd, 3, dir.path()).unwrap();
        let bytes = std::fs::read(&obj.path).unwrap();
        let out = zstd::decode_all(bytes.as_slice()).unwrap();
        assert_eq!(out, b"a\nb\n");
        assert_eq!(obj.uncompressed_bytes, out.len() as u64);
    }

    #[test]
    fn uncompressed_output_streams_with_exact_framing() {
        let dir = tempfile::tempdir().unwrap();
        let batch = sealed_batch(vec![b"a", b"b\n"]);
        let obj = compress_batch(&batch, CompressionType::None, 0, dir.path()).unwrap();
        assert_eq!(std::fs::read(&obj.path).unwrap(), b"a\nb\n");
        assert_eq!(obj.uncompressed_bytes, 4);
        assert_eq!(obj.size_bytes, 4);
    }

    #[test]
    fn single_line_batch_is_byte_exact() {
        // One logical line (newline stripped on read) re-frames to "x\n", which
        // is byte-exact with the covered source range.
        let batch = sealed_batch(vec![b"x"]);
        assert_eq!(batch.to_record_bytes(), b"x\n");
    }

    #[test]
    fn verbatim_preserves_binary_bytes() {
        // Whole-file / binary: a single record with no trailing newline must be
        // emitted exactly, with nothing appended.
        let raw: &[u8] = &[0x00, 0x01, 0xff, 0x42];
        let batch = sealed_batch_framed(vec![raw], true);
        assert_eq!(batch.to_record_bytes(), raw);
    }

    /// A writer that counts the `write` calls it is given.
    struct CountingWriter {
        calls: usize,
        bytes: Vec<u8>,
    }

    impl Write for CountingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.calls += 1;
            self.bytes.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// An uncompressed object reaches the file in MiB-sized writes: 4 MiB of
    /// 100-byte records is a handful of calls, where the default 8 KiB buffer
    /// made it over five hundred. The bytes are the batch's framing, unchanged.
    #[test]
    fn an_uncompressed_object_is_written_in_large_writes() {
        let line = [b'x'; 99];
        let records: Vec<&[u8]> = (0..(4 << 20) / 100).map(|_| &line[..]).collect();
        let batch = sealed_batch(records);
        let mut out = CountingWriter {
            calls: 0,
            bytes: Vec::new(),
        };
        let written = write_uncompressed(&batch, &mut out).unwrap();
        assert_eq!(written, out.bytes.len() as u64);
        assert_eq!(out.bytes, batch.to_record_bytes());
        let ceiling = out.bytes.len() / OBJECT_WRITE_BUFFER_BYTES + 2;
        assert!(
            out.calls <= ceiling,
            "{} writes for {} bytes, at most {ceiling} expected",
            out.calls,
            out.bytes.len()
        );
    }

    #[test]
    fn refuses_unsealed_batch() {
        let dir = tempfile::tempdir().unwrap();
        let mut batch = sealed_batch(vec![b"x"]);
        batch.state = BatchState::Batching;
        let err = compress_batch(&batch, CompressionType::Gzip, 6, dir.path()).unwrap_err();
        assert!(matches!(err, VtopError::InvalidStateForOperation { .. }));
    }
}
