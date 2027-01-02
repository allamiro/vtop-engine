"""The order of the failure. A follower that lags gets the records first and its first
mark, 4, after the last of them. The session has taken that frame when the run is
stopped, and the handler gets to it LATE_MS later."""
p = "crates/vtop-broker/src/replication/network.rs"
s = open(p).read()
old = """        let response =
            beside_the_runtime(|| dispatch_replica_frame(handler.as_ref(), peer_id, frame));
        drop(my_turn);
"""
assert s.count(old) == 1
new = """        if let Message::CommittedHwmUpdate(update) = &frame.message {
            if update.committed_high_watermark <= 4 {
                held = Some(update.clone());
                continue;
            }
        }
        let fifth = match &frame.message {
            Message::ReplicaAppendRequest(one) => one.expected_base_offset == 4,
            Message::ReplicaAppendBatchRequest(many) => {
                many.requests.iter().any(|one| one.expected_base_offset == 4)
            }
            _ => false,
        };
""" + old + """        if fifth {
            if let Some(mut update) = held.take() {
                update.committed_high_watermark = 4;
                let handler = Arc::clone(&handler);
                std::thread::spawn(move || {
                    let wait = std::env::var("LATE_MS").unwrap().parse().unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(wait));
                    let _ = handler.observe_hwm(peer_id, &update);
                });
            }
        }
"""
s = s.replace(old, new)
at = "    loop {\n        let frame = match first.take() {\n"
assert s.count(at) == 1
s = s.replace(at, "    let mut held: Option<CommittedHwmUpdate> = None;\n" + at)
open(p, "w").write(s)
p = "crates/vtop-broker/src/committed_floor.rs"
s = open(p).read()
old = "        if let Err(problem) = self.write_frame(&encode(floor), self.write_slot) {\n"
assert s.count(old) == 1
new = "        eprintln!(\"LATE save {floor} over {} slot {} of {:?} at {:?}\", self.last_persisted, self.write_slot, self.path, std::time::SystemTime::now());\n"
open(p, "w").write(s.replace(old, new + old))
