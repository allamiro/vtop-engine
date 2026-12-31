"""Patches a checked-out engine for the starvation run: client settings and a
slower store from the environment, the stall check off if asked, and a line for
each pass with the partitions in the order they were served. Never merged."""
import sys
root = sys.argv[1]
path = root + "/crates/vtop-adapters/src/kafka_source.rs"
text = open(path).read()
def put(old, new):
    global text
    assert text.count(old) == 1, (text.count(old), old)
    text = text.replace(old, new)
head, tail = text.split("pub fn build_client_config(", 1)
assert "\n    Ok(cc)\n" in tail
text = head + "pub fn build_client_config(" + tail.replace("\n    Ok(cc)\n", """
    for pair in std::env::var("VTOP_SCRATCH_KAFKA").unwrap_or_default().split(',') {
        if let Some((key, value)) = pair.split_once('=') {
            cc.set(key, value.replace(';', ","));
        }
    }
    Ok(cc)
""", 1)
HEAD = "    fn check_stalled_partitions(&mut self) {\n"
if HEAD not in text:
    HEAD = "    fn check_stalled_partitions(&mut self, listened: &[(String, i32)]) {\n"
put(HEAD, HEAD + """        if std::env::var_os("VTOP_SCRATCH_NO_STALL").is_some() {
            return;
        }
        // Once, as if a stalled partition had not come back.
        static SCRATCH_BEGAN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        static SCRATCH_REBUILT: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        let up = SCRATCH_BEGAN.get_or_init(Instant::now).elapsed().as_secs();
        let at = std::env::var("VTOP_SCRATCH_REBUILD_AT").ok();
        let at = at.and_then(|at| at.parse::<u64>().ok());
        if at.is_some_and(|at| up >= at)
            && !SCRATCH_REBUILT.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let rebuilt = self.rebuild_consumer_after_stall();
            eprintln!("SCRATCH rebuilt the client: {rebuilt}");
            return;
        }
""")
put("        let mut first_delivered: HashMap<(usize, i32), i64> = HashMap::new();\n", """        let mut first_delivered: HashMap<(usize, i32), i64> = HashMap::new();
        let mut scratch_order: Vec<(usize, i32)> = Vec::new();
""")
put("                        first_delivered\n                            .entry((idx, msg.partition()))\n", """                        if !first_delivered.contains_key(&(idx, msg.partition())) {
                            scratch_order.push((idx, msg.partition()));
                        }
                        first_delivered
                            .entry((idx, msg.partition()))
""")
put("        match polled {\n", """        {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis());
            let took = Instant::now().duration_since(deadline - max_wait).as_millis();
            let gave: Vec<String> = acc
                .parts
                .iter()
                .map(|((idx, p), part)| format!("{}/{p}:{}", sources[*idx].source_name, part.records.len()))
                .collect();
            eprintln!("SCRATCH pass at_ms={now} took_ms={took} {}", gave.join(" "));
        }
        if !scratch_order.is_empty() {
            let served: Vec<String> = scratch_order
                .iter()
                .map(|(idx, p)| format!("{}/{p}", sources[*idx].source_name))
                .collect();
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis());
            eprintln!("SCRATCH served at_ms={now} kept={} {}", acc.total_records, served.join(" "));
            let read: Vec<String> = acc
                .parts
                .iter()
                .map(|((idx, p), part)| {
                    format!("{}/{p}:{}", sources[*idx].source_name, part.end_offset + 1)
                })
                .collect();
            eprintln!("SCRATCH read at_ms={now} {}", read.join(" "));
        }
        match polled {
""")
put("""            .map_err(|e| VtopError::Source(format!("fetch_metadata: {e}")))?;

        let mut out = Vec::new();
""", """            .map_err(|e| VtopError::Source(format!("fetch_metadata: {e}")))?;
        eprintln!("SCRATCH listed us={}", scratch_began.elapsed().as_micros());

        let mut out = Vec::new();
""")
put("""        // Build a throwaway consumer to fetch metadata.
""", """        // Build a throwaway consumer to fetch metadata.
        let scratch_began = Instant::now();
""")
open(path, "w").write(text)
path = root + "/crates/vtop-upload/src/localfs_backend.rs"
text = open(path).read()
put("""        self.store(local_path, object_uri, checksum.map(|c| c.hex))
""", """        let slower = std::env::var("VTOP_SCRATCH_STORE_MS").ok();
        if let Some(ms) = slower.and_then(|ms| ms.parse().ok()) {
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        }
        static SCRATCH_BEGAN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        let up = SCRATCH_BEGAN.get_or_init(std::time::Instant::now).elapsed().as_secs();
        let fails = std::env::var("VTOP_SCRATCH_STORE_FAILS").ok();
        let fails = fails.is_some_and(|all| {
            all.split(',').any(|w| {
                let (from, to) = w.split_once('-').unwrap_or_default();
                let (from, to) = (from.parse::<u64>(), to.parse::<u64>());
                matches!((from, to), (Ok(from), Ok(to)) if (from..to).contains(&up))
            })
        });
        if fails {
            eprintln!("SCRATCH the store fails");
            return Err(VtopError::Upload("scratch: the store fails".into()));
        }
        self.store(local_path, object_uri, checksum.map(|c| c.hex))
""")
open(path, "w").write(text)
if len(sys.argv) > 2 and sys.argv[2] == "both":
    # Cure A: after a resume, a seek to where each partition goes on.
    path = root + "/crates/vtop-adapters/src/kafka_source.rs"
    text = open(path).read()
    put("""                self.paused.clear();
            }
            let sought = seek_diverged(""", """                for key in self.paused.drain(..) {
                    self.delivered.remove(&key);
                }
            }
            let sought = seek_diverged(""")
    open(path, "w").write(text)

if len(sys.argv) > 2 and sys.argv[2] in ("last", "both"):
    # Cure A2: no pause where the pass ends anyway.
    path = root + "/crates/vtop-adapters/src/kafka_source.rs"
    text = open(path).read()
    put("if acc.is_full(idx) && !paused[idx] {", "if acc.is_full(idx) && !paused[idx] && !acc.all_full(assigned_topics) {")
    open(path, "w").write(text)
