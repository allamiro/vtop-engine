
#[cfg(test)]
mod speed {
    use super::*;
    use std::io::Write;

    fn status(key: &str) -> u64 {
        let text = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = text.lines().find(|l| l.starts_with(key)).unwrap();
        line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024
    }

    /// 1 GiB in 100,000 ranges, against the same file in one.
    #[test]
    #[ignore]
    fn one_pass() {
        const EACH: usize = 10_737;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.log.1");
        let mut out = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
        let (mut chain, mut rows, mut head) = (PrefixChain::new(), Vec::new(), Vec::new());
        let mut last = Vec::new();
        for n in 0..100_000_usize {
            let mut line = format!("{n:020} ").into_bytes();
            line.resize(EACH - 1, b'x');
            line.push(b'\n');
            out.write_all(&line).unwrap();
            if n == 0 { head = line[..ContentFingerprint::MAX_LEN].to_vec(); }
            let start = chain.pos();
            chain.update(&line);
            rows.push(LedgerRow { inode: Some(7), start_byte: start, end_byte: chain.pos(), committed: true,
                content: ContentFingerprint::of(&head), prefix: Some(chain.digest()) });
            last = line;
        }
        out.into_inner().unwrap().sync_all().unwrap();
        rows.reverse();
        let end = chain.pos();
        let inode = inode_of(&std::fs::metadata(&path).unwrap()).unwrap();
        let of = CopyOf { inode, end, min_len: end, content: ContentFingerprint::of(&head).unwrap(),
            tail: continuity::Tail { end, fingerprint: ContentFingerprint::of(&last[last.len() - ContentFingerprint::MAX_LEN..]).unwrap() },
            digest: chain.digest() };
        let one = vec![LedgerRow { start_byte: 0, ..rows[0].clone() }];
        for (what, rows) in [("one range", one.clone()), ("100,000 ranges", rows.clone()), ("one range", one), ("100,000 ranges", rows)] {
            let file = std::fs::File::open(&path).unwrap();
            std::fs::write("/proc/self/clear_refs", "5").unwrap();
            let (before, started) = (status("VmRSS"), std::time::Instant::now());
            let copy = prove_copy(&file, &of, rows, "").unwrap();
            let took = started.elapsed();
            assert_eq!(copy.archived.end, end);
            println!("SUMMARY proof of {} MiB in {what}: {took:.2?}, {before} -> peak {} MiB", end >> 20, status("VmHWM"));
        }
    }
}
