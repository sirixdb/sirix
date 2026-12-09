#!/usr/bin/env python3
"""Behaviour tests of the static dashboard (nightly_dashboard.py)."""

from __future__ import annotations

import contextlib
import io
import json
import re
import sys
import unittest
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "common"))

import nightly_analysis  # noqa: E402
import nightly_dashboard  # noqa: E402
from test_nightly_analysis import ALLOC, CPU, HOSTED, WALL, AnalysisTestCase, Ledger, quiet, stepped  # noqa: E402

VOID = {"meta", "br", "line", "polyline", "circle", "link", "hr", "img", "input"}
EMPTY = {"schema": 1, "groups": [], "workloads": []}
READS = {"id": "reads", "title": "Point reads", "summary": "Reads of one node."}
TEST_MANIFEST = {
    "schema": 1,
    "groups": [READS, {"id": "parts", "title": "Storage components", "collapsed": True, "metrics": [ALLOC]}],
    "workloads": [
        {"id": "A1", "group": "reads", "title": "Encode a page", "benchmark": "AlphaBenchmark.encode", "unit": "encode", "judged": [ALLOC]},
        {"id": "B1", "group": "reads", "title": "Look a key up", "benchmark": "BetaBenchmark.lookup", "unit": "lookup", "judged": [ALLOC]},
        {"id": "N1", "group": "reads", "title": "A benchmark still to come", "benchmark": "NewBenchmark.fresh", "unit": "op", "judged": [ALLOC]},
    ],
}
SHIPPED = Path(__file__).resolve().parent / "dashboard.json"
BENCHMARKS = Path(__file__).resolve().parent / "benchmarks.json"


def requests_of(text: str) -> list[str]:
    """Every address the browser fetches by itself: stylesheets, icons, images, scripts, frames."""
    found = re.findall(r"<(?:link|img|script|iframe|source|embed|object)\b[^>]*?\b(?:href|src|data)=['\"]([^'\"]*)", text)
    return found + re.findall(r"url\(([^)]*)\)", text)


class Balance(HTMLParser):
    """Counts unclosed or stray tags, so a malformed page is a failing test."""

    def __init__(self) -> None:
        super().__init__()
        self.stack: list[str] = []
        self.problems: list[str] = []
        self.refs: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        for name, value in attrs:
            if name in ("href", "src", "action") and value is not None:
                self.refs.append((tag, value))
        if tag not in VOID:
            self.stack.append(tag)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        pass

    def handle_endtag(self, tag: str) -> None:
        if tag in VOID:
            return
        if not self.stack or self.stack[-1] != tag:
            self.problems.append(f"</{tag}> closes {self.stack[-1] if self.stack else 'nothing'}")
            if tag in self.stack:
                while self.stack.pop() != tag:
                    pass
        else:
            self.stack.pop()


class DashboardTest(AnalysisTestCase):

    def analysis(self, use_otava: bool = False) -> dict:
        ledger = Ledger(self.environment)
        ledger.history(
            {
                ("AlphaBenchmark.encode", CPU): stepped(20, 4, 1000.0, 1.05),
                ("AlphaBenchmark.encode", ALLOC): quiet(24, 64.0),
                ("AlphaBenchmark.encode", WALL): stepped(20, 4, 1000.0, 1.2),
                ("BetaBenchmark.lookup", CPU): quiet(24, 20.0),
            }
        )
        releases = [
            {"tag": "sirix-1.0.0-beta7", "date": "2026-12-10"},
            {"tag": "sirix-1.0.0-beta6", "date": "2026-07-11"},
        ]
        return nightly_analysis.analyse(ledger.rows, releases=releases, use_otava=use_otava)

    def page(self, **options: object) -> str:
        options.setdefault("manifest", TEST_MANIFEST)
        return nightly_dashboard.render(self.analysis(), repository="sirixdb/sirix", generated="2026-12-24 20:00 UTC", **options)  # type: ignore[arg-type]

    def test_the_page_is_well_formed_and_titled(self) -> None:
        text = self.page()
        balance = Balance()
        balance.feed(text)
        self.assertEqual([], balance.problems)
        self.assertEqual([], balance.stack)
        self.assertIn("<title>SirixDB nightly benchmarks</title>", text)

    def test_the_page_wears_the_sirix_io_header_footer_and_stylesheet(self) -> None:
        text = self.page()
        self.assertIn("<link rel='stylesheet' href='/css/main.css'>", text)
        self.assertIn("<header class='site-header' id='site-header'>", text)
        self.assertIn("<a href='/dashboard/' class='site-nav__link' aria-current='page'>Benchmarks</a>", text)
        self.assertIn("<footer class='site-footer'>", text)
        self.assertIn("&copy; 2026 Johannes Lichtenberger.", text)  # the year the page was generated
        self.assertIn("<meta name='color-scheme' content='dark'>", text)  # sirix.io is dark only
        self.assertIn("--color-primary:#F47B20", text)  # its tokens, so the palette holds without the stylesheet
        self.assertLess(text.index("site-header"), text.index("<main"))
        self.assertLess(text.index("</main>"), text.index("site-footer"))

    def test_every_workload_has_a_card_with_a_chart_per_shown_series(self) -> None:
        text = self.page()
        self.assertEqual(3, text.count("<article class='card"))  # Alpha, Beta and the pending workload
        # Alpha's pooled allocation, Alpha's CPU time and Beta's CPU time; a hosted wall clock is not drawn.
        self.assertEqual(1, text.count("<figure id='s-"))
        self.assertEqual(3, text.count("<svg viewBox"))
        self.assertIn("CPU time per operation", text)
        self.assertIn("Allocation per operation", text)
        self.assertNotIn("Wall-clock time per operation", text)

    def test_hosted_cpu_time_is_marked_informational_and_allocation_is_judged(self) -> None:
        text = self.page()
        self.assertEqual(2, text.count("informational, not judged"))
        self.assertIn("Only allocation is judged on a hosted runner", text)
        self.assertEqual(2, text.count('class="chart info classes"'))
        allocation = text.index("<strong>Allocation per operation")
        self.assertNotIn("informational", text[allocation : text.index("</figcaption>", allocation)])
        self.assertLess(allocation, text.index("<strong>CPU time per operation"))  # the judged series first

    def test_a_hosted_wall_clock_change_is_neither_drawn_nor_listed(self) -> None:
        ledger = Ledger(self.environment)
        ledger.history({("AlphaBenchmark.encode", WALL): stepped(20, 4, 1000.0, 1.2), ("AlphaBenchmark.encode", ALLOC): quiet(24, 64.0)})
        analysis = nightly_analysis.analyse(ledger.rows, use_otava=False)
        wall = next(series for series in analysis["series"] if series["metric"] == WALL)
        self.assertTrue(wall["changes"])  # analysed and kept in analysis.json ...
        text = nightly_dashboard.render(analysis, repository=None, manifest=EMPTY)
        self.assertNotIn(wall["id"], text)  # ... but not on the page
        self.assertIn("No change point has been detected in any series.", text)
        self.assertEqual(1, text.count("<figure id='s-"))
        # A shown series' change is still listed beside a hidden one.
        both = Ledger(self.environment)
        both.history({("AlphaBenchmark.encode", WALL): stepped(20, 4, 1000.0, 1.2), ("AlphaBenchmark.encode", ALLOC): stepped(20, 4, 64.0, 1.25)})
        text = nightly_dashboard.render(nightly_analysis.analyse(both.rows, use_otava=False), repository=None, manifest=EMPTY)
        self.assertEqual(1, text.count("<td>slower</td>"))
        self.assertIn("Allocation per operation</span>", text)

    def test_a_dedicated_machine_still_shows_its_wall_clock(self) -> None:
        ledger = Ledger(self.environment, runner=None)
        ledger.history({("AlphaBenchmark.encode", WALL): quiet(16, 1000.0)})
        text = nightly_dashboard.render(nightly_analysis.analyse(ledger.rows, use_otava=False), repository=None, manifest=EMPTY)
        self.assertIn("<strong>Wall-clock time per operation", text)
        self.assertEqual(["gh-test"], re.findall(r"<br>([^<]*)</figcaption>", text))  # judged, so not informational
        self.assertNotIn("measured on", text)
        self.assertRegex(text, r"commit [0-9a-f]{12}</title></circle>")

    def test_changes_and_releases_are_drawn_where_they_belong(self) -> None:
        text = self.page()
        self.assertIn('class="cp-conv-304"', text)  # on the CPU-class chart, naming the class
        self.assertIn("<title>gh-test, conv-304: ", text)
        self.assertIn(">1.0.0-beta7<", text)  # inside the nights' range
        self.assertNotIn("1.0.0-beta6", text)  # months before the first night
        # the commit range of the change that began on night 20: the commit of night 19 to that of night 20
        self.assertIn("/compare/" + "14" * 20 + "..." + "15" * 20, text)
        self.assertIn("Detected changes", text)

    def test_nothing_on_the_page_reaches_another_site_or_runs_a_script(self) -> None:
        text = self.page()
        self.assertNotRegex(text, r"(?i)<script|@import|<iframe|<object|<embed|\bon[a-z]+=")
        requests = requests_of(text)
        self.assertEqual({"/css/main.css", "/favicon.ico", "/images/sirix-logo.svg"}, set(requests))
        for ref in requests:  # only the serving site, by a root-relative path
            self.assertRegex(ref, r"^/[^/]")
        balance = Balance()
        balance.feed(text)
        for tag, ref in balance.refs:
            if tag == "a":  # a link is followed only when it is clicked
                self.assertTrue(
                    ref.startswith(("#", "/", "https://github.com/sirixdb/sirix", "https://sirix.discourse.group"))
                    or ref == "analysis.json",
                    ref,
                )

    def test_names_from_the_ledger_cannot_inject_markup(self) -> None:
        analysis = self.analysis()
        analysis["series"][0]["benchmark"] = "<script>alert(1)</script>"
        analysis["series"][0]["name"] = "<b>x</b>"
        text = nightly_dashboard.render(analysis, repository="sirixdb/sirix", manifest=EMPTY)
        self.assertNotIn("<script>alert", text)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", text)

    def test_an_empty_ledger_still_renders(self) -> None:
        empty = nightly_analysis.analyse([], use_otava=False)
        text = nightly_dashboard.render(empty, repository="sirixdb/sirix")
        self.assertIn("none yet", text)
        self.assertIn("No change point has been detected", text)
        # with the shipped manifest every workload is a pending card and nothing is drawn
        workloads = json.loads(SHIPPED.read_text(encoding="utf-8"))["workloads"]
        self.assertEqual(len(workloads), text.count("<article class='card pending'"))
        self.assertNotIn("<svg", text.split("<main", 1)[1].split("</main>", 1)[0])

    def test_a_flat_or_zero_series_does_not_divide_by_zero(self) -> None:
        for level in (0.0, 5.0):
            ledger = Ledger(self.environment)
            ledger.history({("AlphaBenchmark.encode", ALLOC): [level] * 16})
            analysis = nightly_analysis.analyse(ledger.rows, use_otava=False)
            text = nightly_dashboard.render(analysis, repository=None, manifest=EMPTY)
            self.assertIn("<polyline", text)
            self.assertNotRegex(text.lower(), r"\bnan\b|\binf\b")

    def test_a_single_night_series_draws_a_point(self) -> None:
        ledger = Ledger(self.environment)
        ledger.night(0, {("AlphaBenchmark.encode", CPU): 1000.0})
        text = nightly_dashboard.render(nightly_analysis.analyse(ledger.rows, use_otava=False), repository=None, manifest=EMPTY)
        self.assertIn("<circle", text)

    def test_the_summary_counts_judged_series_only(self) -> None:
        text = self.page()
        summary = re.search(r"Judged series on the latest night:</p><div class='strip'>(.*?)</div>", text).group(1)
        # On a hosted runner only Alpha's pooled allocation is judged; the CPU series are informational.
        self.assertEqual(1, sum(int(n) for n in re.findall(r'<span class="pill [^"]+">[^<]*</span> <b>(\d+)</b>', summary)))
        # and the workload that has no night yet is counted apart
        self.assertIn("<span class='pill pending'>pending</span> <b>1</b> workloads", summary)

    def test_values_are_shown_in_units_that_fit(self) -> None:
        cases = {
            (999.0, "ns/op"): "999 ns/op",
            (999.96, "ns/op"): "1000 ns/op",
            (1500.0, "ns/op"): "1.5 µs/op",
            (2.5e6, "ns/op"): "2.5 ms/op",
            (3e9, "ns/op"): "3 s/op",
            (64.0, "B/op"): "64 B/op",
            (2048.0, "B/op"): "2 KiB/op",
            (3 * 2**20, "B/op"): "3 MiB/op",
        }
        for (value, unit), expected in cases.items():
            self.assertEqual(expected, nightly_dashboard.format_value(value, unit))
        # a workload names its operation
        self.assertEqual("188.1 B/move", nightly_dashboard.format_value(188.1, "B/op", "move"))
        self.assertEqual("2.5 ms/commit", nightly_dashboard.format_value(2.5e6, "ns/op", "commit"))
        self.assertEqual("5 widgets", nightly_dashboard.format_value(5.0, "widgets", "move"))

    def test_the_site_directory_holds_the_page_the_data_and_the_pages_marker(self) -> None:
        out = self.base / "site"
        nightly_dashboard.write_site(self.analysis(), out, repository="sirixdb/sirix")
        self.assertEqual({"index.html", "analysis.json", ".nojekyll"}, {p.name for p in out.iterdir()})
        self.assertEqual(24, len(json.loads((out / "analysis.json").read_text(encoding="utf-8"))["series"][0]["nights"]))

    def test_the_command_checks_its_inputs(self) -> None:
        analysis = self.base / "analysis.json"
        analysis.write_text(json.dumps(self.analysis()), encoding="utf-8")
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(
                0,
                nightly_dashboard.main(["--analysis", str(analysis), "--out", str(self.base / "o"), "--repository", "a/b"]),
            )
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(2, nightly_dashboard.main(["--analysis", str(self.base / "none"), "--out", str(self.base / "p")]))
            self.assertEqual(
                2,
                nightly_dashboard.main(
                    ["--analysis", str(analysis), "--out", str(self.base / "q"), "--repository", "a b/c\"d"]
                ),
            )
            bad = self.base / "bad.json"
            bad.write_text(json.dumps({**EMPTY, "workloads": [{"id": "X", "group": "none"}]}), encoding="utf-8")
            self.assertEqual(2, nightly_dashboard.main(["--analysis", str(analysis), "--out", str(self.base / "r"), "--manifest", str(bad)]))
            self.assertFalse((self.base / "r").exists())


class DashboardLabelTest(AnalysisTestCase):
    """CONV-304 Labels on the page: a short label, the full name kept beside it, the identity untouched."""

    METHOD = "JsonWritePathBenchmark.insertNumberAsRightSiblingCommit"
    FIXED = {
        "buildPathSummary": "true", "compressionPipeline": "FFI_LZ4", "deweyIdSiblingDistance": "16",
        "hashKind": "ROLLING", "maxRevisionsToRestore": "3", "storageType": "FILE_CHANNEL",
        "storeChildCount": "true", "storeDiffs": "true", "storeNodeHistory": "false",
        "stringCompressionType": "NONE", "useDeweyIDs": "false", "useTextCompression": "false",
    }  # fmt: skip
    LONG = (
        METHOD + "{buildPathSummary=true,compressionPipeline=FFI_LZ4,deweyIdSiblingDistance=16,hashKind=ROLLING,"
        "maxRevisionsToRestore=3,storageType=FILE_CHANNEL,storeChildCount=true,storeDiffs=true,storeNodeHistory=false,"
        "stringCompressionType=NONE,useDeweyIDs=false,useTextCompression=false,versioningType=SLIDING_SNAPSHOT}"
    )

    def analysis(self, *versionings: str, levels: list[float] | None = None) -> dict:
        """The maintainer's benchmark with one series per versioning type, each a copy of one analysed series."""
        ledger = Ledger(self.environment)
        ledger.history({(self.METHOD, CPU): levels or stepped(20, 4, 1000.0, 1.05)})
        base = nightly_analysis.analyse(ledger.rows, releases=[], use_otava=False)
        template = base["series"][0]
        copies = []
        for versioning in versionings:
            copy = json.loads(json.dumps(template))
            copy["params"] = {**self.FIXED, "versioningType": versioning}
            copy["id"] = "id-" + versioning.lower().replace("_", "-")
            copies.append(copy)
        return {**base, "series": copies}

    def h3s(self, text: str) -> list[str]:
        return re.findall(r"<h3(?: [^>]*)?>(.*?)</h3>", text)

    def render(self, analysis: dict, **options: object) -> str:
        options.setdefault("manifest", EMPTY)  # nothing claims the series: each is a card headed by its label
        options.setdefault("repository", None)
        return nightly_dashboard.render(analysis, generated="x", **options)  # type: ignore[arg-type]

    def test_the_maintainers_example_is_headed_by_class_and_method_and_the_full_name_is_a_detail_row(self) -> None:
        text = self.render(self.analysis("SLIDING_SNAPSHOT"), repository="sirixdb/sirix")
        self.assertIn(f"<h3 title='{self.LONG}'>{self.METHOD}</h3>", text)
        details = re.search(r"<details class='full-name'>(.*?)</details>", text).group(1)
        self.assertIn(f"<code>{self.LONG}</code>", details)
        self.assertIn("full JMH name", details)
        # the long name is nowhere else than in tooltips and the detail row: no heading, link text or chart label
        visible = re.sub(r"<details.*?</details>", "", re.sub(r" title='[^']*'", "", text), flags=re.S)
        self.assertNotIn("buildPathSummary", visible)

    def test_a_workload_card_names_its_series_by_the_label_with_the_full_name_beside_it(self) -> None:
        text = self.render(self.analysis("SLIDING_SNAPSHOT"), manifest=None)  # the shipped manifest: workload W1
        card = re.search(r"<article class='card' id='w-w1'>(.*?)</article>", text, re.S).group(1)
        self.assertIn("<h3>Insert a number and commit</h3>", card)
        self.assertIn(f"<code class='label' title='{self.LONG}'>{self.METHOD}</code>", card)
        self.assertIn(f"<code>{self.LONG}</code>", re.search(r"<details class='full-name'>(.*?)</details>", card).group(1))
        visible = re.sub(r"<details.*?</details>", "", re.sub(r" title='[^']*'", "", text), flags=re.S)
        self.assertNotIn("buildPathSummary", visible)

    def test_the_sets_of_one_method_are_told_apart_by_the_parameter_that_differs_only(self) -> None:
        text = self.render(self.analysis("FULL", "SLIDING_SNAPSHOT"))
        headings = [h for h in self.h3s(text) if h.startswith("JsonWrite")]
        self.assertEqual([f"{self.METHOD}{{versioningType=FULL}}", f"{self.METHOD}{{versioningType=SLIDING_SNAPSHOT}}"], headings)
        self.assertEqual(2, text.count("<article class='card'"))
        self.assertEqual(len(headings), len(set(headings)))
        # one workload claiming both sets keeps them apart by their labels too
        both = self.render(self.analysis("FULL", "SLIDING_SNAPSHOT"), manifest=None)
        card = re.search(r"<article class='card' id='w-w1'>(.*?)</article>", both, re.S).group(1)
        self.assertEqual(
            [f"{self.METHOD}{{versioningType=FULL}}", f"{self.METHOD}{{versioningType=SLIDING_SNAPSHOT}}"],
            re.findall(r"<code class='label'[^>]*>(.*?)</code>", card),
        )

    def test_the_chart_is_labelled_by_the_short_label(self) -> None:
        text = self.render(self.analysis("FULL", "SLIDING_SNAPSHOT"))
        self.assertIn(f'aria-label="CPU time per operation by CPU class, {self.METHOD}{{versioningType=FULL}}"', text)
        self.assertIn(f"<title>CPU time per operation by CPU class, {self.METHOD}{{versioningType=FULL}}</title>", text)

    def test_a_label_that_is_the_full_name_carries_no_tooltip_and_no_detail_row(self) -> None:
        analysis = self.analysis("FULL")
        analysis["series"][0]["params"] = {}
        text = self.render(analysis)
        self.assertIn(f"<h3>{self.METHOD}</h3>", text)
        self.assertNotIn("class='full-name'", text)
        self.assertNotIn("<h3 title", text)

    def test_the_changes_table_links_the_label_and_keeps_the_full_name_as_its_tooltip(self) -> None:
        analysis = self.analysis("FULL", "SLIDING_SNAPSHOT")
        text = self.render(analysis)
        table = text[text.index("<table>"):text.index("</table>")]
        full = self.LONG
        self.assertIn(f"<a href='#s-id-sliding-snapshot' title='{full}'>{self.METHOD}{{versioningType=SLIDING_SNAPSHOT}}</a>", table)
        self.assertNotIn("buildPathSummary", re.sub(r"title='[^']*'", "", table))

    def test_anchors_and_data_keep_the_identity_the_label_does_not_replace(self) -> None:
        analysis = self.analysis("FULL", "SLIDING_SNAPSHOT")
        text = self.render(analysis)
        self.assertIn("<span id='s-id-full'></span>", text)  # an informational series' anchor sits on its class chart
        self.assertIn("<span id='s-id-sliding-snapshot'></span>", text)
        self.assertIn(
            "id='b-jsonwritepathbenchmark-insertnumberasrightsiblingcommit-buildpathsummary-true-"
            "compressionpipeline-ffi-lz4-deweyidsiblingdistance-16-hashkind-rolling-maxrevisionstorestore-3-"
            "storagetype-file-channel-storechildcount-true-storediffs-true-storenodehistory-false-"
            "stringcompressiontype-none-usedeweyids-false-usetextcompression-false-versioningtype-full'",
            text,
        )
        self.assertIn(
            "id='b-jsonwritepathbenchmark-insertnumberasrightsiblingcommit-buildpathsummary-true-"
            "compressionpipeline-ffi-lz4-deweyidsiblingdistance-16-hashkind-rolling-maxrevisionstorestore-3-"
            "storagetype-file-channel-storechildcount-true-storediffs-true-storenodehistory-false-"
            "stringcompressiontype-none-usedeweyids-false-usetextcompression-false-versioningtype-sliding-snapshot'",
            text,
        )
        out = self.base / "site"
        nightly_dashboard.write_site(analysis, out, repository=None, generated="x", manifest=EMPTY)
        written = json.loads((out / "analysis.json").read_text(encoding="utf-8"))
        self.assertEqual(analysis["series"], written["series"])  # no label has been written into the data
        self.assertEqual("SLIDING_SNAPSHOT", written["series"][1]["params"]["versioningType"])

    def test_the_same_ledger_gives_the_same_page_whatever_the_order_of_its_series(self) -> None:
        analysis = self.analysis("FULL", "SLIDING_SNAPSHOT", "DIFFERENTIAL")
        for manifest in (EMPTY, None):
            forward = self.render(analysis, repository="sirixdb/sirix", manifest=manifest)
            backward = self.render({**analysis, "series": list(reversed(analysis["series"]))}, repository="sirixdb/sirix", manifest=manifest)
            self.assertEqual(forward, backward)
            self.assertEqual(forward, self.render(analysis, repository="sirixdb/sirix", manifest=manifest))

    def test_a_full_name_cannot_inject_markup_through_the_tooltip_or_the_detail_row(self) -> None:
        analysis = self.analysis("FULL")
        analysis["series"][0]["params"] = {"x": "'><script>alert(1)</script>"}
        text = self.render(analysis)
        self.assertNotIn("<script>alert", text)
        self.assertIn("&#x27;&gt;&lt;script&gt;alert(1)&lt;/script&gt;", text)
        balance = Balance()
        balance.feed(text)
        self.assertEqual([], balance.problems)
        self.assertEqual([], balance.stack)


class DashboardDetailTest(AnalysisTestCase):

    def analysis_of(self, levels: dict[tuple[str, str], list[float]], **options: object) -> dict:
        ledger = Ledger(self.environment, options.pop("runner", None) if "runner" in options else None)  # type: ignore[arg-type]
        ledger.history(levels)
        return nightly_analysis.analyse(ledger.rows, use_otava=bool(options.get("otava")), releases=options.get("releases", ()))  # type: ignore[arg-type]

    def test_units_change_exactly_at_their_boundaries(self) -> None:
        cases = {
            (1000.0, "ns/op"): "1 µs/op", (999.0, "ns/op"): "999 ns/op", (1e6, "ns/op"): "1 ms/op",
            (999999.0, "ns/op"): "1000 µs/op", (1e9, "ns/op"): "1 s/op", (1023.0, "B/op"): "1023 B/op",
            (1024.0, "B/op"): "1 KiB/op", (2**20, "B/op"): "1 MiB/op", (2**20 - 1, "B/op"): "1024 KiB/op",
            (2**30, "B/op"): "1 GiB/op", (5.0, "widgets"): "5 widgets", (-1500.0, "ns/op"): "-1.5 µs/op",
        }  # fmt: skip
        for (value, unit), expected in cases.items():
            self.assertEqual(expected, nightly_dashboard.format_value(value, unit), (value, unit))

    def test_the_polyline_runs_left_to_right_and_the_higher_the_level_the_higher_it_is_drawn(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", CPU): [10.0, 30.0, 20.0, 40.0] + [25.0] * 12})
        svg = nightly_dashboard.chart_svg(analysis["series"][0], [])
        points = [tuple(map(float, pair.split(","))) for pair in re.search(r'points="([^"]+)"', svg).group(1).split()]
        xs, ys = [x for x, _ in points], [y for _, y in points]
        self.assertEqual(sorted(xs), xs)
        self.assertEqual(84.0, xs[0])  # the plot starts at its left margin, wide enough for the axis labels
        self.assertEqual(640 - 14, xs[-1])  # and ends at its right margin
        self.assertGreater(ys[0], ys[2])  # 10 is drawn below 20
        self.assertGreater(ys[2], ys[1])  # 20 below 30
        self.assertGreater(ys[1], ys[3])  # 30 below 40
        self.assertTrue(all(12.0 <= y <= 190 - 28 for y in ys))  # inside the plot, never over the axes

    def test_equal_spacing_in_days_not_in_nights(self) -> None:
        ledger = Ledger(self.environment)
        for index in (0, 1, 5):
            ledger.night(index, {("AlphaBenchmark.encode", CPU): 100.0 + index})
        svg = nightly_dashboard.chart_svg(nightly_analysis.analyse(ledger.rows, use_otava=False)["series"][0], [])
        xs = [float(pair.split(",")[0]) for pair in re.search(r'points="([^"]+)"', svg).group(1).split()]
        self.assertAlmostEqual((xs[1] - xs[0]) * 5, xs[2] - xs[0], places=1)  # nights 0, 1 and 5

    def test_the_outer_date_labels_are_anchored_inside_the_plot(self) -> None:
        series = self.analysis_of({("AlphaBenchmark.encode", CPU): quiet(16, 1000.0)})["series"][0]
        anchors = re.findall(r'text-anchor="(\w+)">(2026-\d\d-\d\d)<', nightly_dashboard.chart_svg(series, []))
        self.assertEqual([("start", "2026-12-01"), ("middle", "2026-12-08"), ("end", "2026-12-16")], anchors)
        ledger = Ledger(self.environment)
        ledger.night(0, {("AlphaBenchmark.encode", CPU): 100.0})
        one = nightly_analysis.analyse(ledger.rows, use_otava=False)["series"][0]
        self.assertEqual([("middle", "2026-12-01")], re.findall(r'text-anchor="(\w+)">(2026-\d\d-\d\d)<', nightly_dashboard.chart_svg(one, [])))

    def test_a_single_night_is_centred(self) -> None:
        ledger = Ledger(self.environment)
        ledger.night(0, {("AlphaBenchmark.encode", CPU): 100.0})
        svg = nightly_dashboard.chart_svg(nightly_analysis.analyse(ledger.rows, use_otava=False)["series"][0], [])
        self.assertIn('cx="355.0"', svg)  # the middle of the plot between the margins 84 and 626

    def test_a_release_on_the_first_or_last_night_is_marked_and_one_a_day_outside_is_not(self) -> None:
        levels = {("AlphaBenchmark.encode", CPU): quiet(16, 1000.0)}  # nights 2026-12-01 to 2026-12-16
        series = self.analysis_of(levels)["series"][0]
        for date, marked in (("2026-11-30", False), ("2026-12-01", True), ("2026-12-16", True), ("2026-12-17", False)):
            svg = nightly_dashboard.chart_svg(series, [{"tag": "sirix-9.9", "date": date}])
            self.assertEqual(marked, 'class="release"' in svg, date)

    def test_a_downward_change_is_drawn_in_its_own_class_and_a_judged_chart_is_not_dimmed(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", CPU): stepped(20, 4, 1000.0, 0.9)})
        svg = nightly_dashboard.chart_svg(analysis["series"][0], [])
        self.assertIn('class="cp-conv-304 cp-down"', svg)
        self.assertNotIn("chart info", svg)

    def test_the_changes_table_names_direction_detectors_size_and_is_newest_first(self) -> None:
        up = self.analysis_of({("AlphaBenchmark.encode", CPU): stepped(20, 4, 1000.0, 1.05)})
        down = self.analysis_of({("BetaBenchmark.lookup", CPU): stepped(18, 6, 1000.0, 0.9)})
        merged = {**up, "series": up["series"] + down["series"]}
        text = nightly_dashboard.render(merged, repository="sirixdb/sirix", generated="x", manifest=EMPTY)
        rows = re.findall(r"<tr><td class='num'>([\d-]+)</td>.*?<td>(slower|faster)</td><td>(.*?)</td><td class='num'>(.*?)</td>", text)
        self.assertEqual(
            [("2026-12-21", "slower", "conv-304"), ("2026-12-19", "faster", "conv-304")],
            [(a, b, c.split(" <")[0]) for a, b, c, _ in rows],
        )
        self.assertRegex(rows[0][3], r"^\+5\.\d%$")
        self.assertRegex(rows[1][3], r"^-10\.\d%$")

    def test_the_detector_agreement_is_shown_only_when_otava_ran_and_they_differ(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", CPU): stepped(20, 4, 1000.0, 1.05)})
        self.assertNotIn("conv-304-only", nightly_dashboard.render(analysis, repository=None, manifest=EMPTY))
        analysis["otava"] = True
        self.assertIn("conv-304-only", nightly_dashboard.render(analysis, repository=None, manifest=EMPTY))
        analysis["series"][0]["changes"][0]["agreement"] = "both"
        self.assertNotIn("conv-304-only", nightly_dashboard.render(analysis, repository=None, manifest=EMPTY))

    def test_a_change_from_zero_and_an_informational_series_are_marked_in_the_table(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", ALLOC): [0.0] * 20 + [40.0] * 4})
        analysis["series"][0]["changes"][0]["relative_change"] = None
        analysis["series"][0]["informational"] = True
        text = nightly_dashboard.render(analysis, repository=None, manifest=EMPTY)
        self.assertIn("<td class='num'>from zero</td>", text)
        self.assertIn("(informational)", text)

    def test_commits_are_plain_text_without_a_repository_and_links_with_one(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", CPU): stepped(20, 4, 1000.0, 1.05)})
        plain = nightly_dashboard.render(analysis, repository=None, manifest=EMPTY)
        self.assertIn(f"<code>{'14' * 6}..{'15' * 6}</code>", plain)
        self.assertNotRegex(plain, r"github\.com/[^'\"]*/(commit|compare)/")  # the site's own GitHub link stays
        linked = nightly_dashboard.render(analysis, repository="sirixdb/sirix", manifest=EMPTY)
        self.assertIn(f">{'14' * 6}..{'15' * 6}</a>", linked)
        self.assertIn("Apache Otava", nightly_dashboard.render({**analysis, "otava": True}, repository="sirixdb/sirix", manifest=EMPTY))
        self.assertNotIn("Apache Otava as a second opinion", linked)

    def test_the_summary_says_when_no_judged_series_has_a_night(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", WALL): quiet(16, 1000.0)})
        for series in analysis["series"]:
            series["informational"] = True
        self.assertIn("No judged series has a recorded night yet.", nightly_dashboard.render(analysis, repository=None, manifest=EMPTY))

    def test_a_dedicated_card_lists_allocation_then_cpu_then_wall_clock(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", WALL): quiet(16, 1000.0), ("AlphaBenchmark.encode", ALLOC): quiet(16, 64.0),
                                     ("AlphaBenchmark.encode", CPU): quiet(16, 900.0)})  # fmt: skip
        text = nightly_dashboard.render(analysis, repository=None, manifest=EMPTY)
        order = [text.index(title) for title in ("<strong>Allocation per operation", "<strong>CPU time per operation", "<strong>Wall-clock time per operation")]
        self.assertEqual(sorted(order), order)

    def test_pooled_allocation_comes_first_and_cpu_time_has_a_colour_per_class_on_one_chart(self) -> None:
        one = Ledger(self.environment, HOSTED, conditions="class-a")
        one.history({("AlphaBenchmark.encode", CPU): quiet(8, 1000.0), ("AlphaBenchmark.encode", ALLOC): quiet(8, 64.0)})
        two = Ledger(self.environment, HOSTED, conditions="class-b", first_run=1000)
        for index in range(8, 16):
            two.night(index, {("AlphaBenchmark.encode", CPU): 1500.0, ("AlphaBenchmark.encode", ALLOC): 64.0})
        analysis = nightly_analysis.analyse(one.rows + two.rows, use_otava=False)
        text = nightly_dashboard.render(analysis, repository=None, manifest=EMPTY)
        self.assertEqual(1, text.count("<article class='card'"))
        self.assertEqual(1, text.count("<figure id='s-"))  # one allocation chart for both classes
        self.assertIn("<br>all CPU classes, pooled</figcaption>", text)
        self.assertLess(text.index("<strong>Allocation per operation"), text.index("<strong>CPU time per operation"))
        pooled = next(series for series in analysis["series"] if series["pooled"])
        self.assertEqual(16, len(pooled["nights"]))
        self.assertEqual(16, text.count("measured on class-"))  # every pooled night names its CPU class
        self.assertEqual(text.count("<svg viewBox"), 2)  # and one CPU chart for both classes ...
        classes = text[text.index('class="chart info classes"'):]
        classes = classes[: classes.index("</svg>")]
        fills = re.findall(r'<g class="cpu-class" fill="(#[0-9A-Fa-f]{6})">', classes)
        self.assertEqual(2, len(set(fills)))  # ... a colour per class, class-a first as it ran first ...
        self.assertEqual(list(nightly_dashboard.CLASS_COLOURS[:2]), fills)
        self.assertNotIn("<polyline", classes)  # ... and no line that could join two classes
        self.assertEqual(16, classes.count("<circle"))
        self.assertIn("class-a", text[text.index("CPU classes:"):])
        balance = Balance()
        balance.feed(text)
        self.assertEqual([], balance.problems)
        self.assertEqual([], balance.stack)

    def test_a_group_without_parameters_is_named_by_its_benchmark(self) -> None:
        analysis = self.analysis_of({("AlphaBenchmark.encode", CPU): quiet(16, 1000.0)})
        analysis["series"][0]["params"] = {}
        self.assertIn("<h3>AlphaBenchmark.encode</h3>", nightly_dashboard.render(analysis, repository=None, manifest=EMPTY))

    def test_the_files_the_command_writes_are_those_of_write_site(self) -> None:
        analysis = self.base / "analysis.json"
        analysis.write_text(json.dumps(nightly_analysis.analyse([], use_otava=False)), encoding="utf-8")
        out = self.base / "deep" / "site"
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(0, nightly_dashboard.main(["--analysis", str(analysis), "--out", str(out)]))
        self.assertTrue((out / "index.html").is_file())
        self.assertTrue(json.loads((out / "analysis.json").read_text(encoding="utf-8"))["series"] == [])
        for missing in ("--analysis", "--out"):
            arguments = {"--analysis": str(analysis), "--out": str(out)}
            arguments.pop(missing)
            with self.assertRaises(SystemExit) as caught, contextlib.redirect_stderr(io.StringIO()):
                nightly_dashboard.main([item for pair in arguments.items() for item in pair])
            self.assertEqual(2, caught.exception.code)


class ManifestTest(unittest.TestCase):
    """CONV-304 Dashboard: the manifest and its checks."""

    def shipped(self) -> dict:
        return nightly_dashboard.load_manifest(SHIPPED)

    def test_the_shipped_manifest_has_the_workload_groups_and_one_collapsed_component_group(self) -> None:
        manifest = self.shipped()
        self.assertEqual(
            ["Point reads", "Range reads (axes)", "Index (HOT)", "Queries", "Writes", "Time travel", "Diff", "Storage components"],
            [group["title"] for group in manifest["groups"]],
        )
        collapsed = [group for group in manifest["groups"] if group.get("collapsed")]
        self.assertEqual(["storage-components"], [group["id"] for group in collapsed])
        self.assertEqual([ALLOC], collapsed[0]["metrics"])
        for group in manifest["groups"]:
            self.assertTrue(any(w["group"] == group["id"] for w in manifest["workloads"]), group["id"])

    def test_every_entry_of_the_nightly_set_is_claimed_by_exactly_one_workload(self) -> None:
        manifest = self.shipped()
        for entry in self.shipped_series():
            series = {"benchmark": entry["benchmark"], "params": entry["params"]}
            owners = [w["id"] for w in manifest["workloads"] if nightly_dashboard.claims(w, series)]
            self.assertEqual(1, len(owners), (entry, owners))

    @staticmethod
    def shipped_series() -> list[dict[str, Any]]:
        """The JMH entries of the set and every query series of its query legs, each with its group."""
        document = json.loads(BENCHMARKS.read_text(encoding="utf-8"))
        queries = [
            {"benchmark": leg["benchmark"], "group": leg["group"], "params": {**leg["params"], "query": f"q{index}"}}
            for leg in document["queries"]
            for index in leg["queries"]
        ]
        return [*document["benchmarks"], *queries]

    def test_every_entry_of_the_nightly_set_names_the_group_of_the_workload_that_claims_it(self) -> None:
        # benchmarks.json names each entry's dashboard group (CONV-305); this page draws the entry under the
        # group of the workload that claims it. The two must not drift apart.
        manifest = self.shipped()
        group_ids = {group["id"] for group in manifest["groups"]}
        for entry in self.shipped_series():
            self.assertIn(entry["group"], group_ids, entry)
            series = {"benchmark": entry["benchmark"], "params": entry["params"]}
            owner = next(w for w in manifest["workloads"] if nightly_dashboard.claims(w, series))
            self.assertEqual(owner["group"], entry["group"], (entry, owner["id"]))

    def test_a_workload_claims_its_method_with_the_parameters_it_pins(self) -> None:
        workload = {"benchmark": "A.m", "params": {"shape": "X"}}
        self.assertTrue(nightly_dashboard.claims(workload, {"benchmark": "A.m", "params": {"shape": "X", "n": "1"}}))
        self.assertFalse(nightly_dashboard.claims(workload, {"benchmark": "A.m", "params": {"shape": "Y"}}))
        self.assertFalse(nightly_dashboard.claims(workload, {"benchmark": "A.m", "params": {}}))  # not recorded is not equal
        self.assertFalse(nightly_dashboard.claims(workload, {"benchmark": "A.other", "params": {"shape": "X"}}))
        self.assertTrue(nightly_dashboard.claims({"benchmark": "A.m"}, {"benchmark": "A.m", "params": {"shape": "Y"}}))

    def test_a_manifest_that_is_not_valid_is_refused_and_the_page_is_not_rendered(self) -> None:
        workload = {"id": "A1", "group": "reads", "title": "t", "benchmark": "A.m", "unit": "op", "judged": [ALLOC]}
        good = {"schema": 1, "groups": [READS], "workloads": [workload]}
        nightly_dashboard.parse_manifest(good)
        broken = {
            "schema": {**good, "schema": 2},
            "not an object": [],
            "groups not a list": {**good, "groups": {}},
            "unknown group": {**good, "workloads": [{**workload, "group": "writes"}]},
            "duplicate workload": {**good, "workloads": [workload, workload]},
            "duplicate group": {**good, "groups": [READS, READS]},
            "reserved group": {**good, "groups": [READS, {"id": "other", "title": "x"}]},
            "missing title": {**good, "workloads": [{k: v for k, v in workload.items() if k != "title"}]},
            "empty unit": {**good, "workloads": [{**workload, "unit": " "}]},
            "params not strings": {**good, "workloads": [{**workload, "params": {"n": 1}}]},
            "judged not a list": {**good, "workloads": [{**workload, "judged": ALLOC}]},
            "group metrics not a list": {**good, "groups": [{**READS, "metrics": ALLOC}]},
            "workload not an object": {**good, "workloads": ["A.m"]},
        }
        for name, manifest in broken.items():
            with self.subTest(name), self.assertRaises(nightly_dashboard.ManifestError):
                nightly_dashboard.parse_manifest(manifest)
        with self.assertRaises(nightly_dashboard.ManifestError):
            nightly_dashboard.render(nightly_analysis.analyse([], use_otava=False), manifest=broken["unknown group"])

    def test_a_manifest_file_that_cannot_be_read_is_refused(self) -> None:
        with self.assertRaises(nightly_dashboard.ManifestError):
            nightly_dashboard.load_manifest(SHIPPED.parent / "no-such-manifest.json")


class WorkloadTest(AnalysisTestCase):
    """CONV-304 Dashboard: cards per workload, pending workloads, unclaimed series, the chart rules."""

    def analysis(self, levels: dict | None = None) -> dict:
        ledger = Ledger(self.environment)
        ledger.history(levels or {("AlphaBenchmark.encode", ALLOC): quiet(16, 64.0), ("AlphaBenchmark.encode", CPU): quiet(16, 900.0)})
        return nightly_analysis.analyse(ledger.rows, use_otava=False)

    def card(self, text: str, anchor: str) -> str:
        return re.search(rf"<article class='card[^']*' id='{anchor}'>(.*?)</article>", text, re.S).group(1)

    def test_a_workload_without_a_recorded_night_is_pending_and_draws_no_chart(self) -> None:
        text = nightly_dashboard.render(self.analysis(), manifest=TEST_MANIFEST, generated="x")
        self.assertIn("<article class='card pending' id='w-n1'>", text)
        card = self.card(text, "w-n1")
        self.assertIn(nightly_dashboard.PENDING, card)
        self.assertIn("<h3>A benchmark still to come</h3>", card)
        self.assertIn("<code class='label'>NewBenchmark.fresh</code>", card)
        self.assertNotIn("<svg", card)
        self.assertNotIn("<figure", card)
        self.assertIn("1 of 3 measured", text)  # Alpha only: Beta and the new one have no night
        self.assertIn("<article class='card' id='w-a1'>", text)

    def test_a_series_no_workload_claims_is_shown_under_its_label_in_a_group_of_its_own(self) -> None:
        levels = {("AlphaBenchmark.encode", ALLOC): quiet(16, 64.0), ("GammaBenchmark.scan", ALLOC): quiet(16, 8.0)}
        text = nightly_dashboard.render(self.analysis(levels), manifest=TEST_MANIFEST, generated="x")
        other = text[text.index("<section class='group' id='g-other'>"):]
        other = other[: other.index("</section>")]
        self.assertIn("Other benchmarks", other)
        self.assertIn("<h3 title='GammaBenchmark.scan{shape=WIDE}'>GammaBenchmark.scan</h3>", other)  # its label
        self.assertNotIn("AlphaBenchmark", other)
        self.assertIn("<a href='#g-other'>Other benchmarks</a>", text)
        # with every series claimed there is no such group
        self.assertNotIn("g-other", nightly_dashboard.render(self.analysis(), manifest=TEST_MANIFEST, generated="x"))

    def test_the_first_workload_in_manifest_order_claims_a_series(self) -> None:
        first = {"id": "F", "group": "reads", "title": "first", "benchmark": "AlphaBenchmark.encode", "unit": "op", "judged": [ALLOC]}
        manifest = {"schema": 1, "groups": [READS], "workloads": [first, {**first, "id": "S", "title": "second"}]}
        text = nightly_dashboard.render(self.analysis(), manifest=manifest, generated="x")
        self.assertIn("<figure id='s-", self.card(text, "w-f"))
        self.assertIn(nightly_dashboard.PENDING, self.card(text, "w-s"))

    def test_a_card_names_the_operation_and_its_state(self) -> None:
        text = nightly_dashboard.render(self.analysis(), manifest=TEST_MANIFEST, generated="x")
        card = self.card(text, "w-a1")
        self.assertIn("<span class='wid'>A1</span><h3>Encode a page</h3>", card)
        self.assertIn('<span class="pill steady">steady</span>', card.split("</header>")[0])  # the judged series' state
        self.assertRegex(card, r"<strong>Allocation per operation</strong> &mdash; 6\d(\.\d+)? B/encode")
        self.assertRegex(card, r"[\d.]+ ns/encode on gh-test")

    def test_a_collapsed_group_folds_away_and_draws_only_its_metrics(self) -> None:
        component = {"id": "C1", "group": "parts", "title": "Encode a part", "benchmark": "AlphaBenchmark.encode", "unit": "op", "judged": [ALLOC]}
        manifest = {**TEST_MANIFEST, "workloads": [component]}
        text = nightly_dashboard.render(self.analysis(), manifest=manifest, generated="x")
        section = text[text.index("<section class='group' id='g-parts'>"):]
        section = section[: section.index("</section>")]
        self.assertIn("<details class='collapsed'><summary><h2>Storage components", section)
        self.assertIn("<strong>Allocation per operation", section)
        self.assertNotIn("CPU time", section)  # allocation only
        self.assertNotIn("<details class='collapsed' open", section)

    def test_a_workload_note_is_shown_instead_of_the_pending_text(self) -> None:
        note = {"id": "C6", "group": "reads", "title": "t", "benchmark": "X.y", "unit": "op", "judged": [ALLOC], "note": "No allocation leg."}
        text = nightly_dashboard.render(self.analysis(), manifest={"schema": 1, "groups": [READS], "workloads": [note]}, generated="x")
        card = self.card(text, "w-c6")
        self.assertIn("<p class='note'>No allocation leg.</p>", card)
        self.assertNotIn("No recorded night yet", card)

    def test_the_value_range_spans_at_least_a_tenth_of_its_midpoint(self) -> None:
        low, high = nightly_dashboard.value_bounds(100.0, 101.0)
        self.assertGreaterEqual(high - low, 0.10 * 100.5)
        self.assertLessEqual(low, 100.0)
        self.assertGreaterEqual(high, 101.0)
        self.assertEqual((-1.0, 1.0), nightly_dashboard.value_bounds(0.0, 0.0))
        wide_low, wide_high = nightly_dashboard.value_bounds(10.0, 50.0)  # already wide: only the margin is added
        self.assertAlmostEqual(10.0 - 0.12 * 40, wide_low)
        self.assertAlmostEqual(50.0 + 0.12 * 40, wide_high)
        self.assertEqual(0.0, nightly_dashboard.value_bounds(0.5, 10.0)[0])  # never below zero for levels that are not
        # a 1 % step is drawn as a small step, not across the whole plot
        ledger = Ledger(self.environment)
        ledger.history({("AlphaBenchmark.encode", ALLOC): [100.0] * 8 + [101.0] * 8})
        svg = nightly_dashboard.chart_svg(nightly_analysis.analyse(ledger.rows, use_otava=False)["series"][0], [])
        ys = [float(pair.split(",")[1]) for pair in re.search(r'points="([^"]+)"', svg).group(1).split()]
        self.assertLess(max(ys) - min(ys), 0.15 * (nightly_dashboard.HEIGHT - nightly_dashboard.TOP - nightly_dashboard.BOTTOM))

    def test_the_axis_names_the_amount_and_the_caption_the_operation(self) -> None:
        series = self.analysis()["series"]
        alloc = next(s for s in series if s["metric"] == ALLOC)
        svg = nightly_dashboard.chart_svg(alloc, [], per="encode")
        ticks = re.findall(r'text-anchor="end">([^<]+)</text>', svg)
        self.assertEqual(5, len([t for t in ticks if t.endswith(" B")]))
        self.assertIn("B/encode (median of 20)", svg)

    def test_cpu_classes_are_named_short_and_coloured_in_the_order_they_first_ran(self) -> None:
        self.assertEqual("amd-epyc-7763", nightly_dashboard.short_class("github-ubuntu-2404-amd-epyc-7763"))
        self.assertEqual(
            "intel-r-xeon-r-6975p-c-4cpu-15gib",
            nightly_dashboard.short_class("github-ubuntu-24-04-intel-r-xeon-r-6975p-c-4cpu-15gib-3c26e7b2"),
        )
        self.assertEqual("gh-test", nightly_dashboard.short_class("gh-test"))
        series = [
            {"conditions": c, "informational": True, "runner": "hosted", "metric": CPU, "nights": [{"night": n}]}
            for c, n in (("late", "2026-12-05"), ("early", "2026-12-01"), ("judged", "2026-11-01"))
        ]
        series[2]["informational"] = False
        colours = nightly_dashboard.class_colours(series)
        self.assertEqual({"early": nightly_dashboard.CLASS_COLOURS[0], "late": nightly_dashboard.CLASS_COLOURS[1]}, colours)

    def test_the_latest_night_panel_says_when_where_and_how_many_nights(self) -> None:
        ledger = Ledger(self.environment)
        for index in (0, 1, 3):  # night 2 was lost
            ledger.night(index, {("AlphaBenchmark.encode", ALLOC): 64.0})
        analysis = nightly_analysis.analyse(ledger.rows, use_otava=False)
        text = nightly_dashboard.render(analysis, repository="sirixdb/sirix", manifest=EMPTY, generated="2026-12-05 20:00 UTC")
        panel = re.search(r"<dl class='latest'>(.*?)</dl>", text).group(1)
        self.assertIn("<dt>Latest night</dt><dd>2026-12-04</dd>", panel)
        self.assertIn("<dt>Nights recorded</dt><dd>3 of 4 since 2026-12-01</dd>", panel)
        self.assertIn("<dt>Measured</dt><dd>2026-12-01 01:00 UTC</dd>", panel)
        self.assertIn(f"/commit/{'04' * 20}\">{'04' * 6}</a>", panel)
        self.assertIn("<dt>CPU class</dt><dd><span title='gh-test'>gh-test</span></dd>", panel)
        self.assertIn("<dt>Page generated</dt><dd>2026-12-05 20:00 UTC</dd>", panel)


if __name__ == "__main__":
    unittest.main()
