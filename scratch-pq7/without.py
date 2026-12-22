#!/usr/bin/env python3
"""Run the new tests with one part of the change taken out at a time. Each arm
must compile and must fail exactly the tests named for it; then everything
must pass with the change complete."""
import pathlib, re, subprocess, sys

PQ = "crates/vtop-core/src/manifest/pq.rs"
MANIFEST = "crates/vtop-core/src/manifest.rs"
SCRUB = "crates/vtop-cli/src/scrub.rs"
CORE = ["cargo", "test", "--locked", "--no-fail-fast", "-p", "vtop-core", "--features",
        "pq-signatures", "--test", "manifest_signatures"]
CLI = ["cargo", "test", "--locked", "--no-fail-fast", "-p", "vtop-cli",
       "--test", "manifest_signatures", "--test", "integration_metrics_endpoint"]
W = "with_the_feature::"
GOLDEN = {"the_signature_input_is_the_golden_one", "the_verify_key_is_held_in_memory",
          W + "the_golden_signature_verifies"}
CLI_GOLDEN = None  # not asserted for the arms that only touch the core

ARMS = [
    ("the signature is never looked at", MANIFEST,
     "verifier.check(&self.pq, self.pq_base.as_deref())",
     "{ let _ = verifier; PqOutcome::Absent }",
     {"an_unknown_algorithm_is_unsupported", "an_unknown_member_is_unsupported",
      "a_malformed_signature_has_a_named_outcome", "a_signature_nobody_can_check_is_not_checked",
      "the_verify_key_is_held_in_memory", W + "the_golden_signature_verifies",
      W + "a_signature_round_trips_for_every_parameter_set",
      W + "a_change_to_any_field_is_an_invalid_signature", W + "a_changed_signature_is_invalid",
      W + "a_signature_does_not_move_to_another_key_id",
      W + "the_wrong_key_is_told_from_a_missing_one"},
     {"verify_signature_has_an_exit_status_for_every_kind_of_answer",
      "verify_manifest_reports_the_signature_and_fails_when_it_must",
      "verify_manifest_uses_the_configured_keys", "the_scrub_checks_the_signature",
      "a_hostile_signature_key_id_never_becomes_a_label"}),
    ("another domain", PQ, "manifest signature v1\\0\";", "manifest signature v2\\0\";", GOLDEN, None),
    ("the key id is not signed", PQ, '        ("key id", key_id, MAX_KEY_ID_LEN),\n', "",
     GOLDEN | {W + "a_signature_does_not_move_to_another_key_id"}, None),
    ("members this version does not know are not signed", PQ,
     '    super::canonical_auth_bytes_of(unsigned, "manifest")',
     '    if let Some(doc) = unsigned.as_object_mut() { doc.retain(|k, _| !k.starts_with("x_")); }\n'
     '    super::canonical_auth_bytes_of(unsigned, "manifest")',
     GOLDEN | {W + "a_change_to_any_field_is_an_invalid_signature"}, None),
    ("recovery consults the signature", SCRUB,
     "check_with_manifest(backend, keyring, None, rec)",
     "check_with_manifest(backend, keyring, keyring.pq_verifier(), rec)",
     None, {"recovery_does_not_look_at_the_signature"}),
    ("the metric label is the manifest's text", PQ, "None => KEY_LABEL_OTHER,", "None => id,",
     None, {"a_hostile_signature_key_id_never_becomes_a_label"}),
]

bad = []


def run(cmd, want, what):
    done = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    out = done.stdout
    if "error: could not compile" in out or "test result:" not in out:
        print(out[-6000:]); bad.append(f"{what}: did not compile"); return
    got = set(re.findall(r"^test (\S+)(?: - [^.]*)? \.\.\. FAILED$", out, re.M))
    print(f"   failed: {sorted(got)}")
    for block in re.findall(r"^---- .*?(?=^----|^failures:)", out, re.M | re.S):
        lines = [l for l in block.splitlines() if l.strip() and not l.startswith(("stack", "note", "   "))]
        print("     " + "\n     ".join(l[:300] for l in lines[:7]))
    if got != want:
        bad.append(f"{what}: missing {sorted(want - got)}, unexpected {sorted(got - want)}")
    if not want and done.returncode != 0:
        print(out[-3000:]); bad.append(f"{what}: exit {done.returncode}")


for name, path, old, new, core, cli in ARMS:
    print(f"\n=== without: {name}", flush=True)
    f = pathlib.Path(path); text = f.read_text()
    if text.count(old) != 1:
        bad.append(f"{name}: {text.count(old)} matches for the edit"); continue
    f.write_text(text.replace(old, new))
    if core is not None:
        run(CORE, core, name + " (core)")
    if cli is not None:
        run(CLI, cli, name + " (cli)")
    f.write_text(text)
print("\n=== with the change", flush=True)
run(CORE, set(), "with (core)"); run(CLI, set(), "with (cli)")
print("\n" + ("\n".join("FAIL " + b for b in bad) or "every arm failed exactly the tests named for it"))
sys.exit(bool(bad))
