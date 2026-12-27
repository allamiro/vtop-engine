"""Every comparison kind's report, drawn from its synthetic fixture run (#744 section 5).

Each `<kind>_compare` package with a `report.py` provides `fixture.write_run(parent)`,
a complete run with made-up numbers. These tests draw it with the pinned plotting
stack, so they run in the benchmark-charts CI job (the generic benchmarks job has
no matplotlib and skips them).
"""
from __future__ import annotations

import csv
import importlib
import json
import os
import re

import pytest

pytest.importorskip("matplotlib")

from compare_common import regenerate, schema  # noqa: E402
from compare_common import report as creport  # noqa: E402

KINDS = regenerate.kinds()


def _build(kind, tmp_path, name):
    fixture = importlib.import_module(f"{kind}_compare.fixture")
    spec = importlib.import_module(f"{kind}_compare.report").REPORT
    run = fixture.write_run(str(tmp_path / f"runs-{name}"))
    out = tmp_path / f"out-{name}"
    written = creport.build(run, spec, str(tmp_path), doc_path=str(out / "page.md"), img_dir=str(out / "img"))
    return spec, written, out


def test_every_kind_is_found():
    assert "archive" in KINDS


@pytest.mark.parametrize("kind", KINDS)
def test_the_fixture_run_draws_every_chart_and_the_page(kind, tmp_path):
    spec, written, out = _build(kind, tmp_path, "a")
    names = {os.path.basename(p) for p in written}
    for chart in spec.charts:
        assert {f"{chart.name}.png", f"{chart.name}.svg"} <= names
    page = (out / "page.md").read_text()
    assert page.startswith(creport.GENERATED_MARK)
    assert "## Scoreboard" in page and "## Where VTOP is behind, level and ahead" in page
    for chart in spec.charts:
        for metric in chart.metrics:
            # The scoreboard has a VTOP row for every metric (#744 section 8 test 10).
            assert re.search(rf"^\| {re.escape(creport.md_cell(metric.label))} \|", page, re.M), metric.label


def test_a_cell_that_ran_another_profile_is_drawn_and_ranked_in_that_one(tmp_path):
    """The full plan's fault cells run `strong-small` and its like only, and drew as `no row` whatever they found."""
    from archive_compare import fixture
    from archive_compare.report import REPORT

    run = fixture.write_run(str(tmp_path), plan_name="full")
    fixture.update_rows(run, "vector", "store-outage", gaps="7")
    creport.build(run, REPORT, str(tmp_path), doc_path=str(tmp_path / "page.md"), img_dir=str(tmp_path / "img"))
    page = (tmp_path / "page.md").read_text()
    assert "no row" not in page.split("## Scoreboard", 1)[1].split("\n## ", 1)[0]
    assert "In `store-outage`: " in page and "`strong-small`" in page and "the only profile that cell ran" in page
    rows, env = schema.load_run(run, REPORT.kind)
    systems = env["plan"]["systems"]
    profiles = {s: creport.primary_profile(env["plan"], s) for s in systems}
    lost = next(m for c in REPORT.charts if c.name == "archive-outside-fault" for m in c.metrics if m.id == "lost")
    drawn = [creport.value(rows, REPORT.kind, lost, group, s, creport.profile_in(rows, group[0], s, profiles))
             for group in creport.groups(rows, REPORT.kind, lost) for s in systems]
    assert drawn and all(v.summary is not None for v in drawn), drawn
    assert any(v.summary.median >= 7 for v in drawn), "the recorded loss is not in the chart"
    # A cell in which a system ran its primary profile, or two others, is not touched.
    assert creport.profile_in(rows, "drain", "vtop", profiles) == "strong"
    two = [{"cell": "x", "system": "vtop", "profile": p} for p in ("a", "b")]
    assert creport.profile_in(two, "x", "vtop", profiles) == "strong"


def test_secondary_profiles_appear_in_the_tables_and_not_in_the_charts_or_ranking(tmp_path):
    # Review of #906: the full plan runs vtop/verify-off and vector/disk-buffer; their values are in the
    # tables as columns of their own, and the scoreboard still ranks primary profiles only.
    _spec, _written, out = _build("archive", tmp_path, "a")
    page = (out / "page.md").read_text()
    assert "verify-off (secondary)" in page and "disk-buffer (secondary)" in page
    scoreboard = page.split("## Scoreboard", 1)[1].split("\n## ", 1)[0]
    ranked = "\n".join(line for line in scoreboard.splitlines() if line.startswith("|"))
    assert "verify-off" not in ranked and "disk-buffer" not in ranked


@pytest.mark.parametrize("kind", KINDS)
def test_the_output_is_deterministic(kind, tmp_path):
    _spec, first, out_a = _build(kind, tmp_path, "a")
    _spec, second, out_b = _build(kind, tmp_path, "b")
    for path in first:
        if path.endswith((".svg", ".md")):
            other = path.replace(str(out_a), str(out_b))
            with open(path, "rb") as a, open(other, "rb") as b:
                left, right = a.read(), b.read()
            if path.endswith(".md"):  # the page names its own run directory
                left, right = left.replace(b"runs-a", b"runs-x"), right.replace(b"runs-b", b"runs-x")
            assert left == right, path


@pytest.mark.parametrize("kind", KINDS)
def test_a_truncated_run_is_refused_with_exit_2_and_nothing_written(kind, tmp_path):
    fixture = importlib.import_module(f"{kind}_compare.fixture")
    report = importlib.import_module(f"{kind}_compare.report")
    run = fixture.write_run(str(tmp_path / "runs"))
    csv_path = os.path.join(run, f"{report.REPORT.kind.name}.csv")
    with open(csv_path) as handle:
        lines = handle.read().splitlines(keepends=True)
    with open(csv_path, "w") as handle:
        handle.writelines(lines[:-3])
    out = tmp_path / "out"
    code = report.main([run, "--doc", str(out / "page.md"), "--img-dir", str(out / "img")])
    assert code == 2 and not out.exists()


@pytest.mark.parametrize("kind", KINDS)
def test_the_footer_is_in_every_image_s_metadata(kind, tmp_path):
    _spec, written, _out = _build(kind, tmp_path, "a")
    for path in written:
        if path.endswith(".svg"):
            with open(path, encoding="utf-8") as handle:
                assert "host class" in handle.read(), path


def test_report_refuses_when_a_system_has_no_row_in_a_cell_it_was_expected_in(tmp_path):
    from archive_compare import fixture, report

    run = fixture.write_run(str(tmp_path / "runs"))
    csv_path = os.path.join(run, "archive.csv")
    with open(csv_path) as handle:
        lines = handle.read().splitlines(keepends=True)
    kept = [line for line in lines if ",vector,acks,live," not in line]
    assert len(kept) < len(lines)
    with open(csv_path, "w") as handle:
        handle.writelines(kept)
    with pytest.raises(schema.RunRefused, match="vector/acks/live"):
        creport.build(run, report.REPORT, str(tmp_path), doc_path=str(tmp_path / "p.md"),
                      img_dir=str(tmp_path / "img"))


# The plans the hosted runners and the AWS round run do not run every cell (no drain or live cells on a hosted
# plan). A chart whose cells did not run is left out and named, not drawn empty above a table with no rows.
PARTIAL_PLANS = {"archive": "hosted", "spool": "hosted-crash"}


@pytest.mark.parametrize("kind", sorted(PARTIAL_PLANS))
def test_a_plan_that_did_not_run_a_charts_cells_leaves_the_chart_out_and_says_so(kind, tmp_path):
    fixture = importlib.import_module(f"{kind}_compare.fixture")
    spec = importlib.import_module(f"{kind}_compare.report").REPORT
    run = fixture.write_run(str(tmp_path / "runs"), plan_name=PARTIAL_PLANS[kind], host_class="hosted")
    with open(os.path.join(run, f"{spec.kind.name}.csv"), newline="") as handle:
        ran = {row["cell"] for row in csv.DictReader(handle)}
    out = tmp_path / "out"
    written = creport.build(run, spec, str(tmp_path), doc_path=str(out / "page.md"), img_dir=str(out / "img"))
    page = (out / "page.md").read_text()
    names = {os.path.basename(p) for p in written}
    drawn = [c for c in spec.charts if ran & {cell for m in c.metrics for cell in m.cells}]
    left_out = [c for c in spec.charts if c not in drawn]
    assert drawn and left_out, "the partial plan must run some of the charts' cells and not others"
    for chart in drawn:
        assert f"{chart.name}.png" in names and f"![{chart.title}](" in page
    for chart in left_out:
        assert f"{chart.name}.png" not in names and f"![{chart.title}](" not in page
    assert "Not run in this plan, so not drawn: " + ", ".join(c.title for c in left_out) + "." in page


@pytest.mark.parametrize("kind", KINDS)
def test_a_full_plan_draws_every_chart_and_says_nothing_was_left_out(kind, tmp_path):
    _spec, _written, out = _build(kind, tmp_path, "a")
    assert "Not run in this plan" not in (out / "page.md").read_text()


@pytest.mark.parametrize("kind", KINDS)
def test_a_report_json_sends_the_run_s_page_and_images_beside_the_default_ones(kind, tmp_path):
    fixture = importlib.import_module(f"{kind}_compare.fixture")
    spec = importlib.import_module(f"{kind}_compare.report").REPORT
    run = fixture.write_run(str(tmp_path / "runs"))
    with open(os.path.join(run, "report.json"), "w") as handle:
        json.dump({"doc": f"docs/benchmarks/{kind}-comparison-aws.md",
                   "img_dir": f"docs/benchmarks/{spec.img_dir}/aws"}, handle)
    written = creport.build(run, spec, str(tmp_path))
    assert str(tmp_path / "docs" / "benchmarks" / f"{kind}-comparison-aws.md") in written
    assert all(p.startswith(str(tmp_path / "docs" / "benchmarks")) for p in written)
    assert not (tmp_path / "docs" / "benchmarks" / f"{spec.doc_name}.md").exists()
    assert (tmp_path / "docs" / "benchmarks" / spec.img_dir / "aws").is_dir()
    page = (tmp_path / "docs" / "benchmarks" / f"{kind}-comparison-aws.md").read_text()
    assert f"![{spec.charts[0].title}](" + os.path.relpath(
        tmp_path / "docs" / "benchmarks" / spec.img_dir / "aws" / f"{spec.charts[0].name}.png",
        tmp_path / "docs" / "benchmarks") in page


def test_a_report_json_outside_the_kinds_directories_is_refused_as_a_refused_run(tmp_path):
    from archive_compare import fixture, report

    run = fixture.write_run(str(tmp_path / "runs"))
    with open(os.path.join(run, "report.json"), "w") as handle:
        json.dump({"doc": "docs/benchmarks/a.md", "img_dir": "docs/benchmarks/img/a"}, handle)
    with pytest.raises(schema.RunRefused, match="must be a directory under docs/benchmarks/archive/img/"):
        creport.build(run, report.REPORT, str(tmp_path))
    assert not (tmp_path / "docs").exists()


def test_a_refused_verify_fault_row_is_drawn_as_a_refusal_not_a_score(tmp_path):
    # #746: a tool the tap saw issue no GET is refused in verify-fault; the page says so and never ranks it.
    from archive_compare import faults, fixture, report

    run = fixture.write_run(str(tmp_path / "runs"))
    fixture.refuse_verify_fault(run, "vtop", faults.not_applicable("vtop", "strong", 0, [{"method": "HEAD"}]))
    out = tmp_path / "out"
    creport.build(run, report.REPORT, str(tmp_path), doc_path=str(out / "page.md"), img_dir=str(out / "img"))
    page = (out / "page.md").read_text()
    others = page.split("## Rows that are not ok", 1)[1].split("\n## ", 1)[0]
    assert re.search(r"^\| vtop \| strong \| verify-fault \| \d+ \| refused \| verify-fault does not apply", others,
                     re.M), others
    scoreboard = page.split("## Scoreboard", 1)[1].split("\n## ", 1)[0]
    line = next(row for row in scoreboard.splitlines() if row.startswith("| corrupt objects committed past"))
    assert "| refused |" in line and line.rstrip().endswith("| no comparison |"), line
    assert "behind on: corrupt objects committed past" not in page


@pytest.mark.parametrize("kind", ["archive", "spool"])
def test_a_page_says_how_its_run_measured_the_first_object_after_a_restart(kind, tmp_path):
    from compare_common import kills

    fixture = importlib.import_module(f"{kind}_compare.fixture")
    spec = importlib.import_module(f"{kind}_compare.report").REPORT
    run = fixture.write_run(str(tmp_path / "runs"))
    path = os.path.join(run, "environment.json")
    with open(path) as handle:
        env = json.load(handle)
    pages = {}
    for name, marks in (("old", {}), ("new", kills.RECORDED)):
        with open(path, "w") as handle:
            json.dump({**{k: v for k, v in env.items() if k not in kills.RECORDED}, **marks}, handle)
        creport.build(run, spec, str(tmp_path), doc_path=str(tmp_path / f"{name}.md"),
                      img_dir=str(tmp_path / "img"))
        pages[name] = (tmp_path / f"{name}.md").read_text()
    assert kills.OLD_MEASURE in pages["old"] and kills.NEW_MEASURE not in pages["old"]
    assert kills.NEW_MEASURE in pages["new"] and kills.OLD_MEASURE not in pages["new"]
    # Nothing else on the page depends on it.
    assert pages["old"].replace(kills.OLD_MEASURE, "") == pages["new"].replace(kills.NEW_MEASURE, "")


@pytest.mark.parametrize("plan, share", [("full", "ten"), ("verify-readback", "five")])
def test_the_fault_chart_names_the_share_of_objects_its_own_plan_corrupted(plan, share, tmp_path, monkeypatch):
    # `verify-readback` corrupts one object in five (#746), the other plans one in ten.
    from archive_compare import fixture
    from archive_compare.report import REPORT

    drawn, draw = {}, creport.draw_chart
    monkeypatch.setattr(creport, "draw_chart", lambda plt, chart, *rest: (
        drawn.update({chart.name: chart.subtitle}), draw(plt, chart, *rest))[1])
    run = fixture.write_run(str(tmp_path), plan_name=plan)
    creport.build(run, REPORT, str(tmp_path), doc_path=str(tmp_path / "page.md"), img_dir=str(tmp_path / "img"))
    assert f"a read-back of one object in {share}." in (tmp_path / "page.md").read_text()
    assert f"a read-back of one object in {share}." in drawn["archive-verify-fault"]


def test_the_axis_label_stays_inside_the_chart_beside_six_digit_ticks(tmp_path):
    # The fixture's Fluent Bit drains 180,000 lines/s: the ticks pushed "lines/s" off the left edge.
    from spool_compare import fixture
    from spool_compare.report import REPORT

    run = fixture.write_run(str(tmp_path), plan_name="full")
    rows, env = schema.load_run(run, REPORT.kind)
    systems = env["plan"]["systems"]
    plt = creport.setup_matplotlib("test")
    kept = []

    class Keep:
        """pyplot, except that a chart stays open to be measured."""
        close = staticmethod(kept.append)

        def __getattr__(self, name):
            return getattr(plt, name)

    chart = next(c for c in REPORT.charts if c.name == "spool-drain-throughput")
    creport.draw_chart(Keep(), chart, rows, REPORT.kind, systems,
                       {s: creport.primary_profile(env["plan"], s) for s in systems}, {s: s for s in systems},
                       REPORT.group_label, "footer", str(tmp_path))
    (fig,) = kept
    try:
        assert max(fig.axes[0].get_yticks()) >= 100_000
        assert all(ax.yaxis.label.get_window_extent().x0 >= 0 for ax in fig.axes)
    finally:
        plt.close(fig)


def test_every_committed_crash_run_carries_the_note_of_the_old_measure():
    from compare_common import kills

    for kind in ("archive", "spool"):
        for run in regenerate.current_runs(kind):
            with open(os.path.join(run, "environment.json")) as handle:
                env = json.load(handle)
            with open(os.path.join(run, "report.json")) as handle:
                page = os.path.join(regenerate.REPO, json.load(handle)["doc"])
            with open(page) as handle:
                assert kills.measure_note(env) in handle.read(), page


def test_a_corrected_run_says_so_on_its_page_and_on_the_summary():
    """A correction names a committed run, and stands above the first figure of every page that draws it."""
    from compare_common import corrections

    pages = {}
    for kind in ("archive", "spool"):
        for run in regenerate.current_runs(kind):
            with open(os.path.join(run, "report.json")) as handle:
                pages[os.path.basename(run)] = os.path.join(regenerate.REPO, json.load(handle)["doc"])
    assert set(corrections.CORRECTIONS) == {"spool-v0127-rotation", "spool-v0127-crash", "spool-v0127-drain"}
    summary = os.path.join(regenerate.REPO, "docs", "benchmarks", "comparison-summary.md")
    with open(summary) as handle:
        summary_text = handle.read()
    for run_id in corrections.CORRECTIONS:
        assert run_id in pages, f"{run_id} is not a current run: remove its correction, or commit the run"
        with open(pages[run_id]) as handle:
            page = handle.read()
        assert corrections.note(run_id) in page
        assert page.index(corrections.note(run_id)) < page.index("## Scoreboard") < page.index("![")
        assert corrections.note(run_id) in summary_text
    assert corrections.note("a-run-without-one") == ""


def test_a_chart_of_a_column_that_older_live_runs_did_not_fill_is_left_out_and_named(tmp_path):
    from archive_compare import fixture
    from archive_compare.report import REPORT

    title = "Objects written at a steady rate"
    for name, blank in (("new", False), ("old", True)):
        run = fixture.write_run(str(tmp_path / name), plan_name="dec-live")
        if blank:
            for system in ("connect-lenses", "vtop", "vector"):
                fixture.update_rows(run, system, "live", objects="", object_size_p50_bytes="")
        page = tmp_path / name / "page.md"
        creport.build(run, REPORT, str(tmp_path), doc_path=str(page), img_dir=str(tmp_path / name / "img"))
        text = page.read_text()
        assert (f"## {title}" in text) is not blank and ("| object size p50, bytes |" in text) is not blank
        assert (title in text.split("Not run in this plan, so not drawn: ")[1].split("\n")[0]) is blank


def test_a_page_s_heading_names_only_the_products_that_ran():
    # A run of VTOP alone was headed "VTOP, Vector and Fluent Bit", with no figure of the other two on the page.
    title = "Files and a syslog spool to object storage: VTOP, Vector and Fluent Bit"
    assert creport.page_title(title, ["VTOP", "Vector", "Fluent Bit"]) == title
    assert creport.page_title(title, ["VTOP", "Fluent Bit", "Vector"]) == title, "the title's own order is kept"
    assert creport.page_title(title, ["VTOP"]) == "Files and a syslog spool to object storage: VTOP only"
    two = "Files and a syslog spool to object storage: VTOP and Vector"
    assert creport.page_title(title, ["VTOP", "Vector"]) == two
    four = "Upload over a long, lossy and policed link: VTOP, aws-cli, rclone and s5cmd"
    assert creport.page_title(four, ["VTOP", "aws-cli", "rclone", "s5cmd"]) == four
    assert creport.page_title(four, ["VTOP", "rclone", "s5cmd"]) == (
        "Upload over a long, lossy and policed link: VTOP, rclone and s5cmd")


def test_every_committed_page_is_headed_by_the_products_of_its_run():
    for kind in regenerate.kinds():
        spec = importlib.import_module(f"{kind}_compare.report").REPORT
        named = re.split(r", | and ", spec.title.partition(":")[2].strip())
        for run in regenerate.current_runs(kind):
            with open(os.path.join(run, "environment.json"), encoding="utf-8") as handle:
                ran = json.load(handle)["plan"]["systems"]
            doc = f"docs/benchmarks/{spec.doc_name}.md"  # the kind's page, for a run that names none
            if os.path.exists(os.path.join(run, "report.json")):
                with open(os.path.join(run, "report.json"), encoding="utf-8") as handle:
                    doc = json.load(handle).get("doc", doc)
            with open(os.path.join(regenerate.REPO, doc), encoding="utf-8") as handle:
                heading = re.search(r"^# (.+)$", handle.read(), re.M).group(1)
            assert (heading == spec.title) == (len(ran) >= len(named)), f"{doc}: {heading!r} for a run of {ran}"
