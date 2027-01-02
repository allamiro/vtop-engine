---
name: vtop-proving-a-fix
description: Use when fixing a bug or a data loss in vtop-engine, planning the tests or runs for a change, filling in the Evidence section of a pull request, deciding whether a fix is finished, or reviewing a claim that a fault is fixed.
---

# Proving a fix

A fix is finished when four things are shown: the fault happened, every part of the fix is needed, the fault is nowhere else, and the fix loses nothing that the old code kept. A green test suite shows none of them.

Process and merge rules are in `vtop-contributing`, test layers in `ddia-fault-testing`. Recorded losses are in `docs/reference/data-safety-register.md`; read the rows of the same component first, because many fixes there were partial and a later row completes them.

## 1. Before code

- Write the order of events that goes wrong, step by step, with who knows what at each step. If you cannot write it, you do not have the cause.
- Write what the change does in each of these, and test those that can happen:
  - the other side is dead, slow, cut off, or answers late; the request arrives twice; the answer is lost;
  - the state changes between a check and the act;
  - "could not find out" and "the answer is no": two messages and two actions, never one;
  - a crash at each step, then a second run into what the first one left;
  - an older or newer release on the other side, and a restart;
  - time limits against each other, at the defaults and at the smallest allowed settings;
  - an operator who follows every message and every line of the docs literally;
  - a test stand-in that does not enforce what the real one does.

## 2. The evidence, every line filled in

Copy this into the pull request and fill each line. "Not checked" is an answer; an empty line is not.

```text
Order of events:      <the steps>
Fails on old code:    <test name> — <run link> — <the assertion it printed>
Each part needed:     <part> -> <the test that fails when only this part is taken out>   (one line per part)
Same fault elsewhere: file | whole files | syslog spool | Kafka: has it, fixed here / cannot have it, because / not checked
                      SQLite | PostgreSQL, S3 | local directory, segment v1 | v2: the same three answers, where they apply
Lost by the fix:      <histories compared with the base, and the result>
Real processes:       <scenario, or why none>
Still open:           <what the fix does not cover>
Read by:              <who did not write it, at which head, and what was found>
```

- **Fails on old code** means for the right reason. A build error, a timeout or a missing helper proves nothing. Quote the assertion.
- **Each part needed.** Undoing the whole fix shows that *something* in it works. Take out one part at a time, keep the rest, and name the test that fails. A part that no test misses is a gap: write the test, or write down which path it protects and why no test reaches it. Green alone is no reason to take it out. Script it, so that it can run again after every later change: the script replaces one piece of the source, builds, runs the named tests and wants them to fail.
- **Same fault elsewhere.** Look for code that treats one source specially (`SourceType::`, a downcast, a `match` on the source) and go through the ways in: first pass after a start, normal pass, hand-back while running, replay, `once`, shutdown flush; and the states a batch can be in: FAILED, unfinished, VERIFIED and not committed. Add the row in `source_matrix.rs` (`CONTRIBUTING.md`, "Check every source").
- **Lost by the fix.** Run the same generated or listed histories against the base and against the fix, and compare what was kept. Any history that loses something only with the fix blocks it. Look also for the opposite: a range held back for ever, a healthy leader refused, a file never deleted. Each hold needs an exit and a test of the exit.
- **Assertions that pin the fault.** An existing test may expect the wrong number. Change it in the same commit and say why it was wrong.

## 3. Runs

Prove it on a branch with a temporary workflow before the pull request opens, so the pull request opens finished.

- Restore caches there, never save them (`actions/cache/restore`): one scratch target directory pushes `main`'s cache out of the shared limit.
- A "fails without the fix" job passes when the tests fail, and prints which and why. A run that is red on purpose reads as a failure to everybody who follows the link.
- Open every run before you link it. Never link a cancelled one.
- Stacked changes are run together *and* each on its own: a combined run does not show that each one builds.
- A stage counts only for what it really ran. Check in its output which sources and ledgers it covered.

## 4. Readers

- Every change to what is archived, committed, deleted, acknowledged or elected is read by somebody who did not write it, before the pull request opens, whether or not review bots also run. Give them the code and the claim, not your reasoning.
- After a round of fixes the next reader is a new one and reads the result, not only the fixes. Repeat until a round finds nothing that loses data.
- Check each finding in the code before acting on it, and each claimed fix too.

## 5. Written down with the fix

For one of the register's five outcomes (`docs/reference/data-safety-register.md`, "What counts"; a stall is none of them): the register row (keyed by the issue, or by the pull request if there is no issue; introduced in, found, fixed in, *in part* and what is left), `docs/reference/limitations.md` for the rest, the operator page that names the behaviour, the metric and alert. In the pull request, for the release notes that are written when the release is cut: who is affected, how to tell, and, after a loss, that an upgrade does not bring the data back.

## Signs that it is not finished

- "The unit test is green" (was it red?)
- "Reverting the fix makes it fail" (which part?)
- "The other sources do not use this code" (file and line?)
- "It is documented as a limitation" (can a rule close it? A documented loss is the last choice.)
- "It can only happen if..." with no test of that case
