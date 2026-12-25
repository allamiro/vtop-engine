"""Scratch only: how long one pass over a copy takes with one range and with 100,000."""
p = "crates/vtop-adapters/src/file_source/archived.rs"
s = open(p).read().rstrip()
assert s.endswith("}")
s = s[:-1] + """
    #[test]
    fn scratch_speed_of_the_proof() {
        const LINE: usize = 1000;
        let text: Vec<u8> = (0..100_000u32).flat_map(|i| format!("{i:0>999}\\n").into_bytes()).collect();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("copy");
        std::fs::write(&path, &text).unwrap();
        let opened = std::fs::File::open(&path).unwrap();
        let of = file(&text);
        let copy = CopyOf::of(&of, inode_of(&opened.metadata().unwrap()).unwrap()).unwrap();
        for step in [text.len(), LINE] {
            let mut rows = Vec::new();
            let mut chain = PrefixChain::new();
            for (n, part) in text.chunks(step).enumerate() {
                chain.update(part);
                rows.push(LedgerRow {
                    start_byte: (n * step) as u64,
                    end_byte: chain.pos(),
                    prefix: Some(chain.digest()),
                    ..whole(&of)
                });
            }
            rows.reverse();
            let held = rows.len();
            let started = std::time::Instant::now();
            let proven = prove_copy(&opened, &copy, rows, "copy").unwrap();
            assert_eq!(proven.archived.end, text.len() as u64);
            println!("SUMMARY {held} range(s) over {} bytes: {:.2?}", text.len(), started.elapsed());
        }
    }
}
"""
open(p, "w").write(s)
