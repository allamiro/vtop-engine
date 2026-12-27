"""The slow test has to fail in the same starts with the plain words as with the patterns before."""
import pathlib
import re
import subprocess
import sys

FILE = pathlib.Path("crates/vtop-adapters/src/kafka_source.rs")
TEST = "kafka_source::tests::no_start_goes_past_a_record_that_is_not_archived"
WORDS = '        cfg.topic_include_regex = "t".into();\n        cfg.topic_exclude_regex = "_".into();\n'
BREAKS = {
    "rows without an id place a recreated topic": (
        "    if recreated && answers.iter().all(|a| a.topic_id.is_none()) {\n        return None;",
        "    if false && recreated && answers.iter().all(|a| a.topic_id.is_none()) {\n        return None;",
    ),
    "a recreated topic is not known as one": (
        "            if recreated {\n                self.recreated_before_start(topic);\n            }\n",
        "",
    ),
}
original = FILE.read_text()
bad = False
for name, (old, new) in {"nothing broken": ("", ""), **BREAKS}.items():
    said = []
    for how, text in (("plain words", original), ("patterns", original.replace(WORDS, ""))):
        assert how == "plain words" or text != original
        assert not old or text.count(old) == 1, name
        FILE.write_text(text.replace(old, new) if old else text)
        run = subprocess.run(
            ["cargo", "test", "--locked", "-p", "vtop-adapters", "--features", "kafka", "--lib", "--", "--exact", TEST],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        starts = re.findall(r"^(?:\d+ of \d+ starts .*|\(.*partition \d.*)$", run.stdout, re.M)
        result = re.findall(r"^test result.*", run.stdout, re.M)
        print(f"== {name}, {how}: exit {run.returncode}; {result}; {len(starts)} line(s)", *starts[:4], sep="\n", flush=True)
        if not result:
            print(run.stdout[-3000:])
        said.append((run.returncode, starts))
    FILE.write_text(original)
    if said[0] != said[1] or (said[0][0] == 0) != (not old) or (old and "starts skip" not in "".join(said[0][1])):
        bad = True
        print(f"NOT AS EXPECTED: {name}")
sys.exit(bad)
