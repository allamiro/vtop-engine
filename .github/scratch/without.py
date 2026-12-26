"""One place of the change taken out at a time: a named test has to fail."""
import subprocess, sys
B="crates/vtop-broker/src/lib.rs"; T="crates/vtop-broker/src/lease_term.rs"; I="crates/vtop-broker/src/inherited.rs"
N="crates/vtop-broker/src/replication/network.rs"; X="crates/vtop-broker/src/replication/transfer.rs"
G="crates/vtop-kafka/src/gateway.rs"; M="crates/vtop-kafka/src/metadata_offsets.rs"; K="crates/vtop-kafka/src/native.rs"
D="crates/vtop-node/src/data_node.rs"; A="crates/vtop-node/src/lease_agent.rs"; O="crates/vtop-node/src/observe.rs"
def t(crate,*a): return ["cargo","test","--locked","-p",crate,*a]
DL=lambda name: t("vtop-broker","--test","lease_deadline","--",name)
UNIT=lambda crate,name: t(crate,"--lib","--",name)
NODE=lambda name: t("vtop-node","--bin","vtop-node","--",name)
def r(a,b,n=1,at=None):
    def go(s):
        assert s.count(a)==n,(s.count(a),a)
        if at is None: return s.replace(a,b)
        parts=s.split(a); return a.join(parts[:at+1])+b+a.join(parts[at+1:])
    return go
CASES=[
 ("the check itself",B,r("            LeaseStanding::InTime => return Ok(()),\n","            _ => return Ok(()),\n            #[allow(unreachable_patterns)]\n"),DL("a_leader_past_its_deadline_writes_nothing")),
 ("after the read of a fetch",B,r("                if let Err(refusal) = self.may_acknowledge() {\n                    return self.refused(request_id, stream_id, &refusal);\n                }\n",""),DL("a_leader_past_its_deadline_reads_nothing")),
 ("after the fsync",B,r("            Err(refusal) if durability == WireDurability::LocalFsync || refusal.is_for_good() => {","            Err(refusal) if refusal.is_for_good() => {"),DL("a_disk_that_answers_after_the_deadline_is_not_acknowledged")),
 ("the round goes out past the deadline",B,r("            Err(refusal) if durability == WireDurability::LocalFsync || refusal.is_for_good() => {","            Err(refusal) => {"),DL("a_disk_that_answers_after_the_deadline_is_not_acknowledged")),
 ("the stop first",B,lambda s: r("        let message = match standing {\n            LeaseStanding::InTime => return Ok(()),\n","        let message = match standing {\n            LeaseStanding::InTime if stopped => {\n                return Err(Refusal::new(\n                    ErrorCode::Fenced,\n                    \"this broker hands its range back and acknowledges nothing more\",\n                ))\n            }\n            LeaseStanding::InTime => return Ok(()),\n")(r("        if self.acknowledges_nothing.load(Ordering::SeqCst) {\n            return Err(Refusal::new(\n                ErrorCode::Fenced,\n                \"this broker hands its range back and acknowledges nothing more\",\n            ));\n        }\n","        let stopped = self.acknowledges_nothing.load(Ordering::SeqCst);\n")(s)),DL("a_stop_is_for_good_whatever_becomes_of_the_lease")),
 ("the stop itself",B,r("        if self.acknowledges_nothing.load(Ordering::SeqCst) {\n","        if false && self.acknowledges_nothing.load(Ordering::SeqCst) {\n"),DL("a_stop_is_for_good_whatever_becomes_of_the_lease")),
 ("the look after the quorum",B,r("            for item in batch {\n                if let Err(refusal) =\n                    self.check_range(&meta, &item.request.range, item.request.fencing_epoch)\n","            for item in batch {\n                let _ = item;\n                if let Err(refusal) = Ok::<(), Refusal>(())\n"),DL("an_append_that_a_new_leader_overtakes_is_not_acknowledged")),
 ("the stop at all",B,r("        self.acknowledges_nothing.store(true, Ordering::SeqCst);\n",""),DL("an_append_that_meets_a_stop_and_the_deadline")),
 ("node: the stop under the last commit",B,r("        self.acknowledges_nothing.store(true, Ordering::SeqCst);\n",""),NODE("a_deadline_that_passes_under_the_last_commit")),
 ("retention after a produce",B,r("                    if self.may_acknowledge().is_ok() {\n                        self.run_retention(&mut state.segment);\n                    }\n","                    self.run_retention(&mut state.segment);\n"),DL("a_leader_past_its_deadline_deletes_nothing")),
 ("retention after a marker",B,r("            if self.may_acknowledge().is_ok() {\n                self.run_retention(&mut state.segment);\n            }\n","            self.run_retention(&mut state.segment);\n"),DL("a_leader_past_its_deadline_deletes_nothing")),
 ("the counter",B,r("            self.meta_fencing_epoch.count_refused_past_the_deadline();\n",""),DL("a_client_is_told_to_try_again_only_while_a_renewal_can_land")),
 ("try again",B,r("refusal.late == Some(LeaseStanding::Paused)","refusal.late.is_some()"),DL("a_client_is_told_to_try_again_only_while_a_renewal_can_land")),
 ("the gauge",B,r("live && view.standing(epoch) == LeaseStanding::InTime","live"),DL("a_client_is_told_to_try_again_only_while_a_renewal_can_land")),
 ("the lineage",N,r(" || self.may_acknowledge().is_err()",""),DL("a_leader_past_its_deadline_says_nothing_to_its_followers")),
 ("the catch-up",N,r("        if let Err(refusal) = self.may_acknowledge() {\n            return CatchUpRead::Unavailable(refusal.message.to_owned());\n        }\n",""),DL("a_leader_past_its_deadline_says_nothing_to_its_followers")),
 ("the transfer",X,r("        self.broker\n            .may_acknowledge()\n            .map_err(|refusal| (refusal.code, refusal.message.to_owned()))\n","        Ok(())\n"),DL("a_leader_past_its_deadline_sends_no_segments")),
 ("the inherited boundary",I,r(" || self.may_acknowledge().is_err()",""),t("vtop-broker","--test","inherited_records","--","v1_a_leader_past_its_deadline_publishes_no_boundary_and_still_waits")),
 ("a late call ends the wait",I,r("        if meta.lease_active && meta.fencing_epoch == self.held_fencing_epoch() {","        if meta.lease_active && meta.fencing_epoch == self.held_fencing_epoch() && self.may_acknowledge().is_ok() {"),t("vtop-broker","--test","inherited_records","--","v1_a_leader_past_its_deadline_publishes_no_boundary_and_still_waits")),
 ("the monotonic clock",T,r("        if monotonic(Duration::ZERO, self.margin) || wall(0, margin_ms) {","        let _ = monotonic(Duration::ZERO, self.margin);\n        if wall(0, margin_ms) {"),UNIT("vtop-broker","lease_term")),
 ("the wall clock",T,r("|| wall(margin_ms, 0)",""),UNIT("vtop-broker","lease_term")),
 ("a lease that was only read",T,r("        Self::new(LeaseStanding::NotKnownYet)","        Self::new(LeaseStanding::InTime)"),DL("a_lease_that_was_only_read_is_not_served")),
 ("gateway: refuses on a pause",G,r("            LeaseState::Gone | LeaseState::Paused(_) => Some(ErrorCode::NotLeaderOrFollower),","            LeaseState::Gone => Some(ErrorCode::NotLeaderOrFollower),\n            LeaseState::Paused(_) => None,"),t("vtop-kafka","--test","candidate_gateway","--","a_leader_that_is_late")),
 ("gateway: names no leader",G,r("Some(LeaseState::Gone | LeaseState::Paused(_))","Some(LeaseState::Gone)"),t("vtop-kafka","--test","candidate_gateway","--","a_leader_that_is_late")),
 ("gateway: a fetch waits while nobody leads",G,r("                                no_leader = true;\n","                                any_error = true;\n"),UNIT("vtop-kafka","a_fetch_waits_while_nobody_leads")),
 ("gateway: groups go on",G,r("            self.lease.as_ref().map(|lease| lease.lease()),\n            Some(LeaseState::Gone)","            self.lease.as_ref().map(|lease| lease.lease()),\n            Some(LeaseState::Gone | LeaseState::Paused(_))"),UNIT("vtop-kafka","a_gateway_whose_renewal_is_late_keeps_its_groups")),
 ("gateway: the produce goes to the bridge",G,r("        if !self.speaks_for_the_range() {\n            return Err((\n                ErrorCode::NotLeaderOrFollower,","        if self.not_serving(NO_LEADER_EPOCH).is_some() {\n            return Err((\n                ErrorCode::NotLeaderOrFollower,"),t("vtop-kafka","--test","candidate_gateway","--","a_leader_that_is_late")),
 ("node: the deadline also while busy",D,r("let (epoch, live) = snapshot.unwrap_or_else(|| view.published());","let (epoch, live) = snapshot.unwrap_or_default();"),NODE("the_gateway_and_the_probes_compare_the_deadline")),
 ("node: a candidate hands the term on",D,r("        self.view.observe_term(fencing_epoch, term);","        let _ = (fencing_epoch, term);"),NODE("a_renewal_during_the_leader_build_counts_for_the_leader")),
 ("node: a leader's publisher hands it on",A,r("        self.broker\n            .meta_fencing_epoch()\n            .observe_term(fencing_epoch, term);\n","        let _ = (fencing_epoch, term);\n"),NODE("a_leader_whose_agent_stands_still_stops_by_itself")),
 ("agent: counted from the answer",A,r("Some(self.granted(fencing_epoch, made)),","Some({\n                let _ = made;\n                self.granted(fencing_epoch, moment())\n            }),"),NODE("a_granted_that_is_read_late_opens_nothing")),
 ("agent: counted from the first request",A,lambda s: r("            (request(env), made)\n","            (request(env), first)\n")(r("        let make = || {\n            let made = moment();\n","        let first = moment();\n        let make = || {\n            let made = moment();\n")(r(".behind_the_read(fencing_epoch, lease_ms);",".behind_the_read(fencing_epoch, lease_ms)\n                    .filter(|_| false);")(s))),NODE("a_request_that_was_made_again_counts_from_the_second_time")),
 ("agent: a read answers nothing",A,r(".behind_the_read(fencing_epoch, lease_ms);",".behind_the_read(fencing_epoch, lease_ms)\n                    .filter(|_| false);"),NODE("a_read_is_the_answer_that_was_lost")),
 ("agent: two answers lost",A,r(".behind_the_read(fencing_epoch, lease_ms);",".behind_the_read(fencing_epoch, lease_ms)\n                    .filter(|_| false);"),NODE("two_lost_answers_in_a_row_do_not_end_a_leader")),
 ("agent: counted from the read",A,r("Some(made) => Some(HeldUntil::Granted(self.granted(fencing_epoch, made))),","Some(_) => Some(HeldUntil::Granted(self.granted(fencing_epoch, moment()))),"),NODE("a_read_is_the_answer_that_was_lost")),
 ("agent: the same time in two requests",A,r(" && other.made.wall_ms != made.wall_ms",""),NODE("a_read_answers_one_lost_request")),
 ("agent: a deadline that was there before",A,r("        if self.read == Some(request.made.wall_ms.saturating_add(lease_ms)) {\n            return;\n        }\n",""),NODE("a_read_answers_one_lost_request")),
 ("agent: a renewal answers for another epoch",A,r("request.renews.is_none_or(|renewed| renewed == epoch)","request.renews.is_none_or(|renewed| renewed == epoch || true)"),NODE("a_read_of_another_grant_is_not_the_answer_that_was_lost")),
 ("gateway: a long wait is cut",G,r("deadline.min(tokio::time::Instant::now() + NO_LEADER_HOLD)","deadline"),UNIT("vtop-kafka","a_fetch_waits_while_nobody_leads")),
 ("gateway: the lines of a pause",G,r("error == ErrorCode::RequestTimedOut && paused","error == ErrorCode::RequestTimedOut && paused && false"),UNIT("vtop-kafka","a_pause_does_not_write_a_line_for_each_refused_produce")),
 ("bridge: the line of a fenced append",K,r("if error.code == NativeCode::Fenced {","if error.code == NativeCode::Fenced && false {"),UNIT("vtop-kafka","a_pause_does_not_write_a_line_for_each_try_of_a_producer")),
 ("bridge: the line of a held set",K,r("if self.broker.published_lease().1 {","if self.broker.published_lease().1 || true {"),UNIT("vtop-kafka","a_pause_does_not_write_a_line_for_each_try_of_a_producer")),
 ("agent: an operator's grant",A,r("                    .observe_term(fencing_epoch, LeaseTerm::NeverLapses);","                    .observe_term(fencing_epoch, LeaseTerm::Until(LeaseExpiry::of_request(moment(), self.config.lease_duration)));"),NODE("an_operators_grant_never_runs_out")),
 ("agent: demotes by the wall clock only",A,r("            HeldUntil::Granted(expiry) => expiry.passed(now),","            HeldUntil::Granted(expiry) => expiry.passed(Moment { monotonic: now.monotonic - Duration::from_secs(3600), ..now }),"),NODE("a_partitioned_holder_demotes_itself_once_its_deadline_passes")),
 ("the gauge of a scrape",O,r("self.broker.published_lease()","self.broker.meta_fencing_epoch().published()"),NODE("a_scrape_shows_the_pause")),
 ("the gauge of a candidate",O,r("        Some(self.published_lease())","        Some(self.meta_fencing_epoch().published())"),NODE("a_scrape_shows_the_pause")),
]
src={f:open(f).read() for f in {c[1] for c in CASES}}
for n,f,change,_ in CASES:
    try: assert change(src[f])!=src[f]
    except AssertionError as e: sys.exit(f"{n}: {e}")
if "--check" in sys.argv: print(len(CASES),"apply"); sys.exit()
bad=[]
for n,f,change,cmd in CASES:
    open(f,"w").write(change(src[f])); p=subprocess.run(cmd,capture_output=True,text=True); open(f,"w").write(src[f])
    out=p.stdout+p.stderr; print("="*20,n)
    l=[x for x in out.splitlines() if (x.startswith("test ") and x.endswith("FAILED")) or "panicked at" in x]
    i=out.find("panicked at"); print("\n".join(l)); print(out[i:i+300] if i>=0 else ""); sys.stdout.flush()
    if not any(x.endswith("FAILED") for x in l): print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
