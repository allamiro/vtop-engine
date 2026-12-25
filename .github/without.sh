set -euo pipefail
fails(){ git diff HEAD --stat; test -n "$(git diff HEAD)"
  if cargo test -p $1 --locked --test $2 "$3" 2>&1 | tee out.txt; then echo "the test passes without it"; exit 1; fi
  grep -Eq '0 passed; 1 failed' out.txt; git checkout -q HEAD -- crates; }
edit(){ python3 - "$@" <<'P'
import sys
p,a,b=sys.argv[1:]; s=open(p).read(); assert s.count(a)==1,(a,s.count(a)); open(p,'w').write(s.replace(a,b))
P
}
SET=crates/vtop-log/src/segment_set.rs; REP=crates/vtop-broker/src/replication/mod.rs
# The code as it was for a cut inside the tail: a false acknowledgement.
old(){ edit $SET '        self.truncate_tail(offset)
' '        if self.closed_base == u64::MAX { return self.truncate_tail(offset); }
        self.tail_mut().truncate_to(offset)
'; }
old; edit $REP 'Err(error) => return Err(unreadable(base, &error)),' 'Err(_) => continue,'
fails vtop-broker divergence_truncation a_cut_that_fails_never_acknowledges
grep -A8 'panicked' out.txt || true
old; fails vtop-log sim_crash_sweep a_truncation_goes_on_after_an_error
# The follower forgets the cut it owes.
edit $REP 'self.owed_cut.store(offset, Ordering::SeqCst);' ''
fails vtop-broker divergence_truncation a_follower_finishes_a_cut
# An error in the write of the marker is not followed by a reopening.
edit $SET '        let undone = self.active.is_some() && matches!' '        if self.active.is_some() { return Err(error); }
        let undone = self.active.is_some() && matches!'
fails vtop-log sim_crash_sweep a_truncation_goes_on_after_an_error
# A retry held at another offset, and a new record below the log start.
edit $REP '                if !fresh && at_base {' '                if !fresh {'
fails vtop-broker follower_ahead_of_restarted_leader a_retry_held_at_another_offset
edit $REP '                        Err(LogError::OffsetBelowRange { .. }) => {
                            conflict = Some(base);
                            break;
                        }' '                        Err(LogError::OffsetBelowRange { .. }) => continue,'
fails vtop-broker divergence_truncation a_new_record_below_the_followers_log_start
# A range that a half-done retention shortened is refused.
edit $SET '        self.sealed
            .iter()
            .any(|sealed| sealed.base_offset() == base)
            || self.tail_base() == base' '        self.base_offset() == base'
fails vtop-log sim_crash_sweep a_retention_that_fails_does_not_keep
