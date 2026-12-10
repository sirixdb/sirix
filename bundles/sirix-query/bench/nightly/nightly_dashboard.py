#!/usr/bin/env python3
"""A static dashboard of the nightly tier, generated from `analysis.json` (nightly_analysis.py).

The page is organised by *workload*, as the manifest `dashboard.json` lists them: point reads, range
reads over the axes, the HOT indexes, queries, writes, time travel, diff, and one collapsed section of
storage-component micro-benchmarks. A workload names its group, a title, the unit of one operation
and the metrics it is judged by, and claims the series of one JMH method (and, where it gives them,
parameters). Each workload is one card: first its judged series, allocation per operation pooled over
every CPU class of the hosted pool (CONV-304), then one informational chart of its CPU time with one
colour per CPU class, never joined across classes. A workload with no recorded night yet is shown as
pending, not as an empty chart; a series no workload claims is still shown, under its label, in a last
group. The wall-clock series of a hosted runner are analysed but not drawn. On a dedicated machine
every series is judged and drawn.

The page looks like the rest of sirix.io, which serves it at /dashboard/: the site's header, navigation
and footer, its stylesheet (`/css/main.css`, loaded from the serving site) and its dark palette, which
the charts use too. No script runs on the page and it requests nothing from another site.

    nightly_dashboard.py --analysis analysis.json --out DIR [--repository OWNER/NAME] [--manifest dashboard.json]

Writes DIR/index.html and DIR/analysis.json (the data behind the page, for anyone who wants to plot
it differently). Standard library only.

A series is named by its label (CONV-304 Labels): the class and method plus only the parameters that
differ between its series. The full JMH name, which is the series' identity in the ledger, stays in a
tooltip and a detail row.
"""

from __future__ import annotations

import argparse
import datetime
import html
import json
import re
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "common"))

import bench_trend  # noqa: E402
import nightly_analysis  # noqa: E402

DEFAULT_MANIFEST = Path(__file__).resolve().parent / "dashboard.json"
OTHER_GROUP = "other"
CPU_METRIC = "cpu_ns_per_op"
ALLOC_METRIC = "alloc_bytes_per_op"
PENDING = "new – first nights pending"

WIDTH, HEIGHT = 640, 190
LEFT, RIGHT, TOP, BOTTOM = 84, 14, 12, 28
MIN_SPAN = 0.10  # the visible range spans at least this share of its midpoint, so noise is not drawn as a cliff
JUDGED_ORDER = ("cpu_ns_per_op", "alloc_bytes_per_op")
TITLES = {
    "cpu_ns_per_op": "CPU time per operation",
    "alloc_bytes_per_op": "Allocation per operation",
}
STATE_CLASS = {
    bench_trend.DRIFT: "drift",
    bench_trend.UNCONFIRMED: "unconfirmed",
    bench_trend.FASTER: "faster",
    bench_trend.FASTER_UNCONFIRMED: "faster",
    bench_trend.UNSTABLE: "unstable",
}
STATE_ORDER = (bench_trend.DRIFT, bench_trend.UNCONFIRMED, bench_trend.FASTER, bench_trend.FASTER_UNCONFIRMED,
               bench_trend.UNSTABLE, bench_trend.INSUFFICIENT, bench_trend.STEADY)  # fmt: skip
# One colour per CPU class on the informational CPU charts, in the order the classes first ran.
CLASS_COLOURS = ("#42B6F0", "#B794F4", "#4FD1A5", "#F6C453", "#F687B3", "#9CA3AF")

# sirix.io's own tokens (sirixdb.github.io css/main.css, "Midnight Ember"), repeated here so that the page
# keeps its palette when it is opened without the site's stylesheet; the stylesheet itself is linked below.
STYLE = """
:root{color-scheme:dark;--font-sans:'Inter',-apple-system,BlinkMacSystemFont,'Segoe UI',system-ui,sans-serif;
--font-mono:'JetBrains Mono','Fira Code','Cascadia Code',Menlo,monospace;--color-bg:#0e0f11;--color-bg-surface:#161719;
--color-bg-elevated:#1c1d20;--color-bg-muted:#232427;--color-text:#e8e6e3;--color-text-secondary:#9ca3af;
--color-text-muted:#8b93a1;--color-primary:#F47B20;--color-primary-dark:#D96B1A;--color-primary-light:rgba(244,123,32,.12);
--color-accent:#42B6F0;--color-accent-light:rgba(66,182,240,.12);--color-border:rgba(255,255,255,.08);
--radius-sm:.375rem;--radius-md:.5rem;--radius-lg:.75rem;--radius-full:9999px;--max-w-content:1600px;
--drift:#F87171;--unconfirmed:#F6C453;--faster:#4FD1A5;--unstable:#B794F4;--release:#6b7280}
body{margin:0;background:var(--color-bg);color:var(--color-text);font-family:var(--font-sans);line-height:1.6}
a{color:var(--color-primary)}
.dash{max-width:var(--max-w-content);margin-inline:auto;padding:0 1.5rem 4rem}
.dash .page-header{padding:3rem 0 1.5rem}.dash .page-header h1{font-size:2.25rem;line-height:1.1;margin:0}
.dash .eyebrow{display:inline-block;font-size:.75rem;font-weight:600;letter-spacing:.08em;text-transform:uppercase;
color:var(--color-primary);margin-bottom:.5rem}
.dash .lead{color:var(--color-text-secondary);max-width:70ch;margin:.75rem 0 0}
.dash .muted{color:var(--color-text-muted)}.dash code{font:.8125rem var(--font-mono)}
.latest{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,190px),1fr));gap:1px;background:var(--color-border);
border:1px solid var(--color-border);border-radius:var(--radius-lg);overflow:hidden;margin:1.5rem 0}
.latest div{background:var(--color-bg-surface);padding:.75rem 1rem;min-width:0}
.latest dt{font-size:.75rem;text-transform:uppercase;letter-spacing:.06em;color:var(--color-text-muted)}
.latest dd{margin:.15rem 0 0;font-weight:600;overflow-wrap:anywhere}
.strip{display:flex;flex-wrap:wrap;gap:.5rem;margin:1rem 0}
.strip>span{font-size:.875rem;margin-right:.6rem}
.strip b{font-variant-numeric:tabular-nums}
.groups{display:flex;flex-wrap:wrap;gap:.4rem;margin:1.25rem 0}
.groups a{font-size:.875rem;color:var(--color-text-secondary);border:1px solid var(--color-border);border-radius:var(--radius-md);
padding:.25rem .7rem;text-decoration:none}.groups a:hover{color:var(--color-text);border-color:var(--color-primary)}
.banner{border:1px solid var(--color-border);border-left:3px solid var(--color-accent);background:var(--color-bg-surface);
padding:.75rem 1rem;margin:1rem 0;border-radius:var(--radius-md);color:var(--color-text-secondary);font-size:.9375rem}
.banner strong{color:var(--color-text)}
.dash h2{font-size:1.5rem;line-height:1.2;margin:2.5rem 0 .25rem}
.dash h2 .count{font-size:.875rem;font-weight:500;color:var(--color-text-muted);margin-left:.5rem}
.group-summary{color:var(--color-text-secondary);margin:0 0 1rem}
table{border-collapse:collapse;width:100%;background:var(--color-bg-surface);border:1px solid var(--color-border);border-radius:var(--radius-md)}
th,td{text-align:left;padding:.45rem .75rem;border-bottom:1px solid var(--color-border);vertical-align:top;font-size:.875rem}
th{font-weight:600;color:var(--color-text-secondary)}td.num{font-variant-numeric:tabular-nums;white-space:nowrap}
.pill{display:inline-block;padding:0 .55rem;border-radius:var(--radius-full);border:1px solid currentColor;font-size:.75rem;
line-height:1.5rem;white-space:nowrap;color:var(--color-text-muted)}
.pill.drift{color:var(--drift)}.pill.unconfirmed{color:var(--unconfirmed)}.pill.faster{color:var(--faster)}
.pill.unstable{color:var(--unstable)}.pill.pending{color:var(--color-accent)}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,560px),1fr));gap:1rem;align-items:start}
.card{background:var(--color-bg-surface);border:1px solid var(--color-border);border-radius:var(--radius-lg);padding:1rem 1.1rem;min-width:0}
.card.pending{border-style:dashed;background:transparent}
.card header{display:flex;flex-wrap:wrap;align-items:baseline;gap:.35rem .6rem}
.card h3{font-size:1.0625rem;line-height:1.35;margin:0;flex:1 1 16rem;min-width:0}
.card .wid{font:600 .75rem var(--font-mono);color:var(--color-primary);background:var(--color-primary-light);
border-radius:var(--radius-sm);padding:.1rem .4rem}
.card .label{display:block;font:.75rem var(--font-mono);color:var(--color-text-muted);overflow-wrap:anywhere;margin-top:.2rem}
.card .note{font-size:.875rem;color:var(--color-text-secondary);margin:.5rem 0 0}
details.full-name{margin:.1rem 0 0;font-size:.75rem;color:var(--color-text-muted)}details.full-name summary{cursor:pointer}
details.full-name code{overflow-wrap:anywhere}
details.collapsed>summary{cursor:pointer;list-style:revert}details.collapsed>summary h2{display:inline}
figure{margin:.9rem 0 0;min-width:0}figcaption{font-size:.8125rem;color:var(--color-text-secondary);margin-bottom:.2rem}
figcaption strong{color:var(--color-text);font-weight:600}svg{width:100%;height:auto;display:block}
svg text{fill:var(--color-text-muted);font:11px var(--font-sans)}svg .grid{stroke:var(--color-border);stroke-width:1}
svg .line{fill:none;stroke:var(--color-primary);stroke-width:2}svg .dot{fill:var(--color-primary)}
svg .info .line{stroke:var(--color-text-muted);stroke-dasharray:4 3}svg .info .dot{fill:var(--color-text-muted)}
svg .dot.drift{fill:var(--drift)}svg .dot.unconfirmed{fill:var(--unconfirmed)}svg .dot.faster{fill:var(--faster)}
svg .release{stroke:var(--release);stroke-width:1;stroke-dasharray:1 3}
svg .cp-conv-304{stroke:var(--drift);stroke-width:1.6}svg .cp-otava{stroke:var(--unconfirmed);stroke-width:1.6;stroke-dasharray:5 3}
svg .cp-down{stroke:var(--faster)}
.legend{display:flex;flex-wrap:wrap;gap:.3rem 1.1rem;font-size:.8125rem;color:var(--color-text-muted);margin:.5rem 0}
.legend i{display:inline-block;width:22px;height:0;border-top:2px solid;vertical-align:middle;margin-right:.35rem}
.legend b{display:inline-block;width:9px;height:9px;border-radius:50%;vertical-align:middle;margin-right:.35rem}
.generated{margin-top:2.5rem;color:var(--color-text-muted);font-size:.8125rem}
@media (max-width:768px){.site-header__menu-toggle{display:none!important}
.site-nav{display:block!important;position:static!important;transform:none!important;height:auto!important;padding:0!important;
background:none!important;border:0!important;overflow-x:auto;min-width:0;flex:1 1 auto;margin-left:.5rem}.site-nav__list{flex-direction:row!important;align-items:center!important;width:max-content;margin-left:auto}
.site-nav__mega-menu{display:none!important}.site-nav__link{padding:.25rem .45rem!important;font-size:.8125rem!important;white-space:nowrap}
.site-nav__link--cta{margin:0 0 0 .25rem!important}.site-header__logo-text{display:none}.dash{padding-inline:1rem}}
"""

GITHUB_ICON = (
    '<svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M12 0C5.37 0 0 5.37 0 12c0 '
    "5.31 3.435 9.795 8.205 11.385.6.105.825-.255.825-.57 0-.285-.015-1.23-.015-2.235-3.015.555-3.795-.735-4.035-1.41-.135-.345-.72"
    "-1.41-1.23-1.695-.42-.225-1.02-.78-.015-.795.945-.015 1.62.87 1.845 1.23 1.08 1.815 2.805 1.305 3.495.99.105-.78.42-1.305.765"
    "-1.605-2.67-.3-5.46-1.335-5.46-5.925 0-1.305.465-2.385 1.23-3.225-.12-.3-.54-1.53.12-3.18 0 0 1.005-.315 3.3 1.23.96-.27 1.98"
    "-.405 3-.405s2.04.135 3 .405c2.295-1.56 3.3-1.23 3.3-1.23.66 1.65.24 2.88.12 3.18.765.84 1.23 1.905 1.23 3.225 0 4.605-2.805 "
    "5.625-5.475 5.925.435.375.81 1.095.81 2.22 0 1.605-.015 2.895-.015 3.3 0 .315.225.69.825.57A12.02 12.02 0 0024 12c0-6.63-5.37"
    '-12-12-12z"/></svg>'
)

# The header and footer of sirix.io (sirixdb.github.io _includes/header.html and footer.html), same classes and links.
SITE_HEADER = (
    "<a class='skip-link' href='#main-content'>Skip to content</a>"
    "<header class='site-header' id='site-header'><div class='site-header__inner'>"
    "<a href='/' class='site-header__logo'><img src='/images/sirix-logo.svg' alt='' class='site-header__logo-icon'>"
    "<span class='site-header__logo-text'>SirixDB</span></a>"
    "<nav class='site-nav' id='site-nav' aria-label='Main navigation'><ul class='site-nav__list'>"
    "<li><a href='/' class='site-nav__link'>Home</a></li>"
    "<li><a href='/docs/index.html' class='site-nav__link'>Docs</a></li>"
    "<li><a href='/docs/get-involved.html' class='site-nav__link'>Get involved</a></li>"
    "<li><a href='/dashboard/' class='site-nav__link' aria-current='page'>Benchmarks</a></li>"
    "<li><a href='/contact.html' class='site-nav__link'>Contact</a></li>"
    f"<li><a href='https://github.com/sirixdb/sirix' class='site-nav__link site-nav__link--cta'>{GITHUB_ICON} GitHub</a></li>"
    "</ul></nav></div></header>"
)


def site_footer(year: str) -> str:
    links = (
        ("Documentation", (("/docs/getting-started.html", "Getting Started"), ("/docs/index.html", "Introduction"),
                           ("/docs/features.html", "Features"), ("/docs/architecture.html", "Architecture"),
                           ("/docs/rest-api.html", "REST API"))),
        ("Developers", (("/docs/jsoniq-api.html", "JSONiq API"), ("/docs/python-sdk.html", "Python SDK"),
                        ("/docs/transactional-cursor-api.html", "Cursor API"), ("https://github.com/sirixdb/sirix", "GitHub"))),
        ("Community", (("/docs/get-involved.html", "Get involved"), ("https://sirix.discourse.group", "Forum"),
                       ("/blog.html", "Blog"), ("/contact.html", "Contact"))),
    )  # fmt: skip
    columns = "".join(
        f"<div class='site-footer__links'><h2 class='site-footer__heading'>{heading}</h2><ul>"
        + "".join(f"<li><a href='{href}'>{text}</a></li>" for href, text in items)
        + "</ul></div>"
        for heading, items in links
    )
    return (
        "<footer class='site-footer'><div class='site-footer__inner'><div class='site-footer__grid'>"
        "<div class='site-footer__brand'><div class='site-footer__logo-link'>"
        "<img src='/images/sirix-logo.svg' alt='' class='site-footer__logo-icon'><div class='site-footer__logo'>SirixDB</div></div>"
        "<p class='site-footer__tagline'>An evolutionary, bitemporal document store.</p></div>"
        f"{columns}</div><div class='site-footer__bottom'><p>&copy; {html.escape(year)} Johannes Lichtenberger. "
        "<a href='/LICENSE.txt'>Website license</a>.</p></div></div></footer>"
    )


# --- manifest ---------------------------------------------------------------------------------------


class ManifestError(ValueError):
    """The workload manifest cannot be used."""


def _text(entry: Mapping[str, Any], name: str, where: str) -> str:
    value = entry.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(f"{where}: '{name}' must be a non-empty string")
    return value


def parse_manifest(data: Any) -> dict[str, Any]:
    """Check a manifest and return it: groups, then workloads that each name a known group."""
    if not isinstance(data, dict) or data.get("schema") != 1:
        raise ManifestError("manifest: expected an object with schema 1")
    groups, workloads = data.get("groups"), data.get("workloads")
    if not isinstance(groups, list) or not isinstance(workloads, list):
        raise ManifestError("manifest: 'groups' and 'workloads' must be lists")
    group_ids: set[str] = set()
    for index, group in enumerate(groups):
        where = f"group {index}"
        if not isinstance(group, dict):
            raise ManifestError(f"{where}: must be an object")
        gid = _text(group, "id", where)
        _text(group, "title", where)
        if gid in group_ids or gid == OTHER_GROUP:
            raise ManifestError(f"{where}: duplicate or reserved id '{gid}'")
        group_ids.add(gid)
        metrics = group.get("metrics")
        if metrics is not None and (not isinstance(metrics, list) or not all(isinstance(m, str) for m in metrics)):
            raise ManifestError(f"{where}: 'metrics' must be a list of metric names")
    workload_ids: set[str] = set()
    for index, workload in enumerate(workloads):
        where = f"workload {index}"
        if not isinstance(workload, dict):
            raise ManifestError(f"{where}: must be an object")
        wid = _text(workload, "id", where)
        if wid in workload_ids:
            raise ManifestError(f"{where}: duplicate id '{wid}'")
        workload_ids.add(wid)
        if _text(workload, "group", where) not in group_ids:
            raise ManifestError(f"{where}: unknown group '{workload['group']}'")
        for name in ("title", "benchmark", "unit"):
            _text(workload, name, where)
        params = workload.get("params", {})
        if not isinstance(params, dict) or not all(isinstance(v, str) for v in params.values()):
            raise ManifestError(f"{where}: 'params' must map names to string values")
        judged = workload.get("judged")
        if not isinstance(judged, list) or not all(isinstance(m, str) for m in judged):
            raise ManifestError(f"{where}: 'judged' must be a list of metric names")
    return data


def load_manifest(path: Path) -> dict[str, Any]:
    try:
        return parse_manifest(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, json.JSONDecodeError) as error:
        raise ManifestError(f"{path}: {error}") from error


def claims(workload: Mapping[str, Any], series: Mapping[str, Any]) -> bool:
    """A workload claims a series of its benchmark whose parameters include every one the workload pins."""
    if series["benchmark"] != workload["benchmark"]:
        return False
    params = series["params"]
    return all(name in params and str(params[name]) == value for name, value in workload.get("params", {}).items())


def assign(all_series: Sequence[Mapping[str, Any]], manifest: Mapping[str, Any]) -> tuple[dict[str, list], list]:
    """The shown series of every workload, the first workload in manifest order claiming a series, and those
    no workload claims."""
    claimed: dict[str, list[Mapping[str, Any]]] = {workload["id"]: [] for workload in manifest["workloads"]}
    unclaimed: list[Mapping[str, Any]] = []
    for series in all_series:
        if not is_shown(series):
            continue
        owner = next((w for w in manifest["workloads"] if claims(w, series)), None)
        if owner is None:
            unclaimed.append(series)
        else:
            claimed[owner["id"]].append(series)
    return claimed, unclaimed


# --- values and charts --------------------------------------------------------------------------------


def _date(night: str) -> datetime.date:
    return datetime.date.fromisoformat(night)


def is_shown(series: Mapping[str, Any]) -> bool:
    """Every series except a hosted runner's wall clock, which the page leaves out (CONV-304)."""
    return not (
        series["runner"] == "hosted"
        and series["metric"] != CPU_METRIC
        and not bench_trend.is_machine_independent(series["metric"])
    )


def title_of(metric: str) -> str:
    return TITLES.get(metric, "Wall-clock time per operation" if metric.endswith("_per_op") else metric)


def format_value(value: float, unit: str, per: str | None = None) -> str:
    """A level with a unit that fits it: ns/op as ns, µs, ms or s; B/op as B, KiB, MiB, GiB.

    `per` names the operation instead of "op" (`B/move`)."""
    suffix_of = f"/{per}" if per else "/op"
    if unit == "ns/op":
        for limit, divisor, suffix in ((1e9, 1e9, "s"), (1e6, 1e6, "ms"), (1e3, 1e3, "µs")):
            if abs(value) >= limit:
                return f"{value / divisor:.4g} {suffix}{suffix_of}"
        return f"{value:.4g} ns{suffix_of}"
    if unit == "B/op":
        for limit, divisor, suffix in ((2**30, 2**30, "GiB"), (2**20, 2**20, "MiB"), (2**10, 2**10, "KiB")):
            if abs(value) >= limit:
                return f"{value / divisor:.4g} {suffix}{suffix_of}"
        return f"{value:.4g} B{suffix_of}"
    return f"{value:.4g} {unit}".strip()


def value_bounds(low: float, high: float) -> tuple[float, float]:
    """The visible range of a chart: the levels with a margin, spanning at least MIN_SPAN of its midpoint."""
    middle = (low + high) / 2
    if high - low < MIN_SPAN * abs(middle):
        half = MIN_SPAN * abs(middle) / 2
        low, high = middle - half, middle + half
    elif high - low <= 1e-12:
        return low - 1.0, high + 1.0
    pad = (high - low) * 0.12
    return (max(0.0, low - pad) if low >= 0 else low - pad), high + pad


class _Frame:
    """The axes of one chart: a date range in days and a value range."""

    def __init__(self, days: Sequence[int], levels: Sequence[float]) -> None:
        self.first, self.last = min(days), max(days)
        self.span = max(self.last - self.first, 1)
        self.low, self.high = value_bounds(min(levels), max(levels))
        self.plot_w, self.plot_h = WIDTH - LEFT - RIGHT, HEIGHT - TOP - BOTTOM

    def x(self, day: int) -> float:
        return LEFT + self.plot_w * ((day - self.first) / self.span if self.last > self.first else 0.5)

    def y(self, value: float) -> float:
        return TOP + self.plot_h * (1 - (value - self.low) / (self.high - self.low))

    def axes(self, unit: str, per: str | None, releases: Sequence[Mapping[str, str]]) -> list[str]:
        out = []
        for step in range(5):
            value = self.low + (self.high - self.low) * step / 4
            y = self.y(value)
            out.append(f'<line class="grid" x1="{LEFT}" y1="{y:.1f}" x2="{WIDTH - RIGHT}" y2="{y:.1f}"/>')
            # The axis names the amount only (`31.7 MiB`); the caption above the chart says what one operation is.
            tick = format_value(value, unit, per).rsplit("/", 1)[0]
            out.append(f'<text x="{LEFT - 6}" y="{y + 4:.1f}" text-anchor="end">{html.escape(tick)}</text>')
        for day in sorted({self.first, self.first + self.span // 2, self.last}):
            # The outer labels are anchored inside the plot so that neither is cut off by the edge of the chart.
            anchor = "start" if day == self.first and self.last > self.first else "end" if day == self.last and self.last > self.first else "middle"
            out.append(
                f'<text x="{self.x(day):.1f}" y="{HEIGHT - 8}" text-anchor="{anchor}">'
                f"{datetime.date.fromordinal(day).isoformat()}</text>"
            )
        for release in releases:
            day = _date(release["date"]).toordinal()
            if self.first <= day <= self.last:
                x = self.x(day)
                out.append(
                    f'<line class="release" x1="{x:.1f}" y1="{TOP}" x2="{x:.1f}" y2="{TOP + self.plot_h}"/>'
                    f'<text x="{x + 3:.1f}" y="{TOP + 9}" >{html.escape(release["tag"].removeprefix("sirix-"))}</text>'
                )
        return out


def _change_lines(series: Mapping[str, Any], frame: _Frame, prefix: str = "") -> list[str]:
    """A vertical line per detector at the first night of each change of a series; `prefix` names the series."""
    out = []
    for change in series["changes"]:
        x = frame.x(_date(change["night"]).toordinal())
        for detector in change["detectors"]:
            klass = f"cp-{detector}" + (" cp-down" if change["direction"] == bench_trend.DOWNWARD else "")
            out.append(
                f'<line class="{klass}" x1="{x:.1f}" y1="{TOP}" x2="{x:.1f}" y2="{TOP + frame.plot_h}">'
                f"<title>{html.escape(prefix)}{html.escape(detector)}: {html.escape(change['previous_commit'][:12])}.."
                f"{html.escape(change['commit'][:12])}</title></line>"
            )
    return out


def chart_svg(
    series: Mapping[str, Any], releases: Sequence[Mapping[str, str]], label: str | None = None, per: str | None = None
) -> str:
    """One series as an inline SVG: the nights' levels, state-coloured, with change and release markers.

    `label` is how the series is named in the chart's description; the series' own name when absent.
    """
    nights = series["nights"]
    info = " info" if series["informational"] else ""
    label = f"{title_of(series['metric'])}, {series['name'] if label is None else label}"
    if not nights:
        return f'<svg viewBox="0 0 {WIDTH} 40" role="img" aria-label="{html.escape(label)}"><text x="8" y="22">no recorded night</text></svg>'
    days = [_date(entry["night"]).toordinal() for entry in nights]
    frame = _Frame(days, [e["level"] for e in nights])
    out = [
        f'<svg viewBox="0 0 {WIDTH} {HEIGHT}" role="img" aria-label="{html.escape(label)}" class="chart{info}">',
        f"<title>{html.escape(label)}</title>",
        *frame.axes(series["unit"], per, releases),
    ]
    out.extend(_change_lines(series, frame))
    points = " ".join(f"{frame.x(day):.1f},{frame.y(e['level']):.1f}" for day, e in zip(days, nights))
    out.append(f'<g class="series{info}"><polyline class="line" points="{points}"/>')
    for day, entry in zip(days, nights):
        klass = STATE_CLASS.get(entry["state"], "")
        radius = 3.6 if klass else 2.6
        klass = f"dot {klass}".strip()
        where = f", measured on {entry['conditions']}" if series.get("pooled") and entry.get("conditions") else ""
        tip = (
            f"{entry['night']}: {format_value(entry['level'], series['unit'], per)} "
            f"(median of {entry['processes']}), {entry['state']}, commit {entry['commit'][:12]}{where}"
        )
        out.append(
            f'<circle class="{klass}" cx="{frame.x(day):.1f}" cy="{frame.y(entry["level"]):.1f}" r="{radius}">'
            f"<title>{html.escape(tip)}</title></circle>"
        )
    out.append("</g></svg>")
    return "".join(out)


def class_chart_svg(
    members: Sequence[Mapping[str, Any]],
    releases: Sequence[Mapping[str, str]],
    colours: Mapping[str, str],
    label: str,
    per: str | None = None,
) -> str:
    """The informational series of several CPU classes on one chart: one colour per class, a dot per night,
    and no line, so that no class is ever joined to another."""
    entries = [(series, entry) for series in members for entry in series["nights"]]
    label = f"{title_of(members[0]['metric'])} by CPU class, {label}"
    if not entries:
        return f'<svg viewBox="0 0 {WIDTH} 40" role="img" aria-label="{html.escape(label)}"><text x="8" y="22">no recorded night</text></svg>'
    frame = _Frame([_date(e["night"]).toordinal() for _s, e in entries], [e["level"] for _s, e in entries])
    out = [
        f'<svg viewBox="0 0 {WIDTH} {HEIGHT}" role="img" aria-label="{html.escape(label)}" class="chart info classes">',
        f"<title>{html.escape(label)}</title>",
        *frame.axes(members[0]["unit"], per, releases),
    ]
    for series in members:
        out.extend(_change_lines(series, frame, f"{short_class(series['conditions'])}, "))
    for series in members:
        colour = colours.get(series["conditions"], CLASS_COLOURS[-1])
        out.append(f'<g class="cpu-class" fill="{colour}">')
        for entry in series["nights"]:
            tip = (
                f"{entry['night']}: {format_value(entry['level'], series['unit'], per)} (median of {entry['processes']}), "
                f"{short_class(series['conditions'])}, commit {entry['commit'][:12]}"
            )
            out.append(
                f'<circle cx="{frame.x(_date(entry["night"]).toordinal()):.1f}" cy="{frame.y(entry["level"]):.1f}" r="3.4">'
                f"<title>{html.escape(tip)}</title></circle>"
            )
        out.append("</g>")
    out.append("</svg>")
    return "".join(out)


def short_class(conditions: str) -> str:
    """A CPU class as a reader names it: the conditions id without the hosted-image prefix and the hash."""
    text = re.sub(r"-[0-9a-f]{8}$", "", conditions)
    return re.sub(r"^github-ubuntu-(?:\d+-)+", "", text)


def class_colours(all_series: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    """One colour per CPU class of the informational series, in the order of each class's first night."""
    first: dict[str, tuple[str, str]] = {}
    for series in all_series:
        if series["informational"] and series["nights"] and is_shown(series):
            night = min(entry["night"] for entry in series["nights"])
            if series["conditions"] not in first or night < first[series["conditions"]][0]:
                first[series["conditions"]] = (night, series["conditions"])
    ordered = sorted(first.values())
    return {conditions: CLASS_COLOURS[min(index, len(CLASS_COLOURS) - 1)] for index, (_night, conditions) in enumerate(ordered)}


# --- page parts -----------------------------------------------------------------------------------------


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def _state_pill(state: str) -> str:
    return f'<span class="pill {STATE_CLASS.get(state, state)}">{html.escape(state)}</span>'


def _commit_link(repository: str | None, commit: str) -> str:
    short = html.escape(commit[:12])
    return f'<a href="https://github.com/{html.escape(repository)}/commit/{commit}">{short}</a>' if repository else f"<code>{short}</code>"


def _range_link(repository: str | None, change: Mapping[str, Any]) -> str:
    if not repository:
        return f"<code>{html.escape(change['previous_commit'][:12])}..{html.escape(change['commit'][:12])}</code>"
    href = f"https://github.com/{repository}/compare/{change['previous_commit']}...{change['commit']}"
    text = f"{change['previous_commit'][:12]}..{change['commit'][:12]}"
    return f'<a href="{html.escape(href)}">{html.escape(text)}</a>'


def _tooltip(series: Mapping[str, Any], labels: Mapping[Any, str]) -> str:
    """A title attribute holding the full name, only where the label is shorter than it."""
    full = nightly_analysis.full_name(series)
    return f" title='{html.escape(full)}'" if labels[nightly_analysis.group_key(series)] != full else ""


def _changes_table(
    analysis: Mapping[str, Any], repository: str | None, labels: Mapping[Any, str], titles: Mapping[str, str]
) -> str:
    rows = []
    for series in analysis["series"]:
        if not is_shown(series):
            continue
        for change in series["changes"]:
            rows.append((change["night"], series, change))
    if not rows:
        return '<p class="muted">No change point has been detected in any series.</p>'
    lines = [
        "<table><thead><tr><th>Night</th><th>Series</th><th>Direction</th><th>Detectors</th>"
        "<th>Change</th><th>Commits</th></tr></thead><tbody>"
    ]
    # Newest first; changes of one night are ordered by label, so the page does not depend on the series order.
    rows.sort(key=lambda item: (labels[nightly_analysis.group_key(item[1])], item[1]["id"], item[2]["direction"]))
    for night, series, change in sorted(rows, key=lambda item: item[0], reverse=True):
        relative = change["relative_change"]
        shown = "from zero" if relative is None else f"{100 * relative:+.1f}%"
        note = " <span class='muted'>(informational)</span>" if series["informational"] else ""
        workload = titles.get(series["id"])
        prefix = f"{html.escape(workload)} &middot; " if workload else ""
        agreement = (
            f" <span class='muted'>{html.escape(change['agreement'])}</span>"
            if analysis["otava"] and change["agreement"] != "both"
            else ""
        )
        lines.append(
            f"<tr><td class='num'>{html.escape(night)}</td>"
            f"<td>{prefix}<a href='#s-{series['id']}'{_tooltip(series, labels)}>"
            f"{html.escape(labels[nightly_analysis.group_key(series)])}</a> "
            f"<span class='muted'>{html.escape(title_of(series['metric']))}</span>{note}</td>"
            f"<td>{'slower' if change['direction'] == bench_trend.UPWARD else 'faster'}</td>"
            f"<td>{html.escape(', '.join(change['detectors']))}{agreement}</td>"
            f"<td class='num'>{shown}</td><td>{_range_link(repository, change)}</td></tr>"
        )
    lines.append("</tbody></table>")
    return "".join(lines)


def _summary(analysis: Mapping[str, Any], pending: int) -> str:
    counts: dict[str, int] = {}
    for series in analysis["series"]:
        if series["informational"] or not series["nights"] or not is_shown(series):
            continue
        state = series["nights"][-1]["state"]
        counts[state] = counts.get(state, 0) + 1
    parts = [f"<span>{_state_pill(name)} <b>{counts[name]}</b></span>" for name in STATE_ORDER if name in counts]
    if pending:
        parts.append(f"<span><span class='pill pending'>pending</span> <b>{pending}</b> workloads</span>")
    if not counts:
        lead = '<p class="muted">No judged series has a recorded night yet.</p>'
        return lead + (f"<div class='strip'>{''.join(parts)}</div>" if parts else "")
    return f"<p class='muted' style='margin:1rem 0 0'>Judged series on the latest night:</p><div class='strip'>{''.join(parts)}</div>"


def _run_time(run: str | None) -> str | None:
    """The start of a run from its id (`20261206T014216Z-…`), as `2026-12-06 01:42 UTC`."""
    match = re.match(r"(\d{4})(\d\d)(\d\d)T(\d\d)(\d\d)\d\dZ", run or "")
    return f"{match[1]}-{match[2]}-{match[3]} {match[4]}:{match[5]} UTC" if match else None


def _latest_panel(analysis: Mapping[str, Any], repository: str | None, generated: str) -> str:
    latest = analysis["latest_night"]
    entries = [e for s in analysis["series"] for e in s["nights"] if e["night"] == latest]
    nights = sorted({e["night"] for s in analysis["series"] for e in s["nights"]})
    cells = [("Latest night", html.escape(str(latest or "none yet")))]
    if entries:
        newest = max(entries, key=lambda e: e.get("run") or "")
        measured = _run_time(newest.get("run"))
        if measured:
            cells.append(("Measured", html.escape(measured)))
        cells.append(("Commit", _commit_link(repository, newest["commit"])))
        classes = sorted({e["conditions"] for e in entries if e.get("conditions")})
        if classes:
            cells.append(("CPU class", ", ".join(f"<span title='{html.escape(c)}'>{html.escape(short_class(c))}</span>" for c in classes)))
    if analysis.get("first_night") and latest:
        calendar = (_date(latest) - _date(analysis["first_night"])).days + 1
        cells.append(("Nights recorded", f"{len(nights)} of {calendar} since {html.escape(analysis['first_night'])}"))
    cells.append(("Page generated", html.escape(generated)))
    return "<dl class='latest'>" + "".join(f"<div><dt>{name}</dt><dd>{value}</dd></div>" for name, value in cells) + "</dl>"


def _lead(analysis: Mapping[str, Any], repository: str | None) -> str:
    otava = " with Apache Otava as a second opinion" if analysis["otava"] else ""
    rule = (
        f"<a href='{html.escape(f'https://github.com/{repository}/blob/main/spec/CONV-conventions.md#conv-304--nightly-trend-tier')}'>CONV-304</a>"
        if repository
        else "CONV-304"
    )
    return (
        "<p class='lead'>Every night the head of <code>main</code> is built and its workloads are measured in fresh "
        "processes on a GitHub-hosted runner: point and range reads, the HOT indexes, queries, writes, time travel and "
        f"diff. Allocation per operation is judged by the nightly trend rule ({rule}){otava}, pooled over every CPU "
        "class the runner pool hands out.</p>"
    )


def _figure(series: Mapping[str, Any], releases: Sequence[Mapping[str, str]], label: str, per: str | None, heading: str) -> str:
    latest = series["nights"][-1] if series["nights"] else None
    title = title_of(series["metric"])
    tag = " <span class='pill'>informational, not judged</span>" if series["informational"] else ""
    current = (
        f" &mdash; {html.escape(format_value(latest['level'], series['unit'], per))} {_state_pill(latest['state'])}"
        if latest
        else ""
    )
    return (
        f"<figure id='s-{series['id']}'><figcaption><strong>{html.escape(title)}</strong>{tag}{current}"
        f"<br>{html.escape(heading)}</figcaption>{chart_svg(series, releases, label, per)}</figure>"
    )


def _series_order(series: Mapping[str, Any]) -> tuple:
    metric = series["metric"]
    rank = 0 if metric == ALLOC_METRIC else 1 if metric.startswith(bench_trend.WORK_COUNTER_PREFIX) else 2 + (
        JUDGED_ORDER.index(metric) if metric in JUDGED_ORDER else len(JUDGED_ORDER))  # fmt: skip
    return (series["informational"], rank, series["conditions"], series["id"])


def _card(
    workload: Mapping[str, Any] | None,
    members: Sequence[Mapping[str, Any]],
    *,
    group: Mapping[str, Any],
    labels: Mapping[Any, str],
    colours: Mapping[str, str],
    releases: Sequence[Mapping[str, str]],
) -> str:
    """One workload, or one unclaimed benchmark when `workload` is None."""
    metrics = group.get("metrics")
    shown = sorted((s for s in members if metrics is None or s["metric"] in metrics), key=_series_order)
    per = workload["unit"] if workload else None
    keys = sorted({nightly_analysis.group_key(s) for s in members})
    if workload:
        anchor, title = f"w-{_slug(workload['id'])}", workload["title"]
    else:
        anchor, title = f"b-{_slug(nightly_analysis.full_name(members[0]))}", labels[keys[0]]
    pending = not any(s["nights"] for s in shown)
    out = [f"<article class='card{' pending' if pending else ''}' id='{anchor}'><header>"]
    if workload:
        out.append(f"<span class='wid'>{html.escape(workload['id'])}</span>")
    out.append(f"<h3{'' if workload else _tooltip(members[0], labels)}>{html.escape(title)}</h3>")
    judged = [s for s in shown if not s["informational"] and s["nights"]]
    if pending:
        out.append(f"<span class='pill pending'>{html.escape(PENDING)}</span>")
    elif judged:
        out.append(_state_pill(judged[0]["nights"][-1]["state"]))
    out.append("</header>")
    # The changes table lists every shown series, so one whose metric the group does not draw keeps an anchor here.
    out.extend(f"<span id='s-{s['id']}'></span>" for s in members if metrics is not None and s["metric"] not in metrics)
    for key in keys:
        sample = next(s for s in members if nightly_analysis.group_key(s) == key)
        label, full = labels[key], nightly_analysis.full_name(sample)
        if workload:
            out.append(f"<code class='label'{_tooltip(sample, labels)}>{html.escape(label)}</code>")
        if label != full:
            out.append(f"<details class='full-name'><summary>full JMH name</summary><code>{html.escape(full)}</code></details>")
    if workload and not members:
        out.append(f"<code class='label'>{html.escape(workload['benchmark'])}</code>")
    if workload and workload.get("note"):
        out.append(f"<p class='note'>{html.escape(workload['note'])}</p>")
    if pending:
        if not (workload and workload.get("note")):
            out.append(
                "<p class='note'>No recorded night yet: its charts appear with the first night that measures it, "
                "and it is judged once it has the nights CONV-304 asks for.</p>"
            )
        out.append("</article>")
        return "".join(out)
    several = len(keys) > 1
    informational_cpu: list[Mapping[str, Any]] = []
    for series in shown:
        if series["informational"] and series["metric"] == CPU_METRIC:
            informational_cpu.append(series)
            continue
        label = labels[nightly_analysis.group_key(series)]
        if series.get("pooled"):
            heading = "all CPU classes, pooled"
        else:
            heading = f"{series['conditions']}{' (informational)' if series['informational'] else ''}"
        if several:
            heading = f"{label} · {heading}"
        out.append(_figure(series, releases, label, per, heading))
    if informational_cpu:
        for key in keys:
            group_members = [s for s in informational_cpu if nightly_analysis.group_key(s) == key]
            if not group_members:
                continue
            label = labels[key]
            ids = " ".join(f"s-{s['id']}" for s in group_members)
            latest = max((s for s in group_members if s["nights"]), key=lambda s: s["nights"][-1]["night"], default=None)
            current = (
                f" &mdash; {html.escape(format_value(latest['nights'][-1]['level'], latest['unit'], per))} on "
                f"{html.escape(short_class(latest['conditions']))}"
                if latest
                else ""
            )
            # Every class keeps its own anchor, so that links to a class series still land on its chart.
            anchors = "".join(f"<span id='s-{s['id']}'></span>" for s in group_members)
            out.append(
                f"<figure data-series='{html.escape(ids)}'>{anchors}<figcaption><strong>CPU time per operation</strong> "
                f"<span class='pill'>informational, not judged</span>{current}<br>"
                f"{'%s · ' % html.escape(label) if several else ''}one colour per CPU class</figcaption>"
                f"{class_chart_svg(group_members, releases, colours, label, per)}</figure>"
            )
    out.append("</article>")
    return "".join(out)


def _class_legend(colours: Mapping[str, str]) -> str:
    if not colours:
        return ""
    items = "".join(
        f"<span title='{html.escape(c)}'><b style='background:{colour}'></b>{html.escape(short_class(c))}</span>"
        for c, colour in colours.items()
    )
    return f"<div class='legend'><span>CPU classes:</span>{items}</div>"


def render(
    analysis: Mapping[str, Any],
    *,
    repository: str | None = None,
    generated: str | None = None,
    manifest: Mapping[str, Any] | None = None,
) -> str:
    """The whole page as text."""
    manifest = parse_manifest(manifest) if manifest is not None else load_manifest(DEFAULT_MANIFEST)
    labels = nightly_analysis.series_labels(analysis["series"])
    claimed, unclaimed = assign(analysis["series"], manifest)
    colours = class_colours(analysis["series"])
    releases = analysis["releases"]
    stamp = generated or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    year = stamp[:4] if stamp[:4].isdigit() else str(datetime.datetime.now(datetime.timezone.utc).year)
    titles = {s["id"]: w["title"] for w in manifest["workloads"] for s in claimed[w["id"]]}
    pending = sum(1 for w in manifest["workloads"] if not any(s["nights"] for s in claimed[w["id"]]))
    groups = list(manifest["groups"])
    others: dict[str, list[Mapping[str, Any]]] = {}
    for series in unclaimed:
        others.setdefault(nightly_analysis.full_name(series), []).append(series)
    if others:
        groups.append({"id": OTHER_GROUP, "title": "Other benchmarks", "summary": "Recorded series that no workload of dashboard.json claims."})
    page = [
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>",
        "<meta name='viewport' content='width=device-width,initial-scale=1'><meta name='color-scheme' content='dark'>",
        "<title>SirixDB nightly benchmarks</title>",
        "<link rel='shortcut icon' type='image/x-icon' href='/favicon.ico'>",
        "<link rel='stylesheet' href='/css/main.css'>",
        f"<style>{STYLE}</style></head><body>",
        SITE_HEADER,
        "<main class='page-content dash' id='main-content' tabindex='-1'>",
        "<header class='page-header'><span class='eyebrow'>Benchmarks</span><h1>SirixDB nightly benchmarks</h1>",
        _lead(analysis, repository),
        "</header>",
        _latest_panel(analysis, repository, stamp),
        _summary(analysis, pending),
        "<nav class='groups' aria-label='Workload groups'>"
        + "".join(f"<a href='#g-{g['id']}'>{html.escape(g['title'])}</a>" for g in groups)
        + "<a href='#changes'>Detected changes</a></nav>",
        "<div class='banner'><strong>Only allocation is judged on a hosted runner.</strong> Allocation does not "
        "depend on the CPU model, so its nights are pooled over every CPU class into one series per workload. "
        "CPU time differs between CPU classes and moves with a shared runner's neighbours by more than the 2% "
        "bound night to night: it is drawn one colour per CPU class, never joined across classes, never judged and "
        "never opens an issue. Wall-clock time is not shown here; it will be judged on a dedicated benchmark machine.</div>",
        "<div class='legend'>"
        "<span><i style='border-color:var(--color-primary)'></i>judged series</span>"
        "<span><i style='border-color:var(--drift)'></i>CONV-304 change (the judge)</span>"
        "<span><i style='border-color:var(--unconfirmed);border-top-style:dashed'></i>Apache Otava change point</span>"
        "<span><i style='border-color:var(--release);border-top-style:dotted'></i>release tag</span></div>",
        _class_legend(colours),
    ]
    for group in groups:
        if group["id"] == OTHER_GROUP:
            cards = [
                _card(None, others[name], group=group, labels=labels, colours=colours, releases=releases)
                for name in sorted(others)
            ]
        else:
            workloads = [w for w in manifest["workloads"] if w["group"] == group["id"]]
            cards = [
                _card(w, claimed[w["id"]], group=group, labels=labels, colours=colours, releases=releases)
                for w in workloads
            ]
        measured = sum(1 for card in cards if "class='card pending'" not in card)
        heading = (
            f"<h2>{html.escape(group['title'])}<span class='count'>{measured} of {len(cards)} measured</span></h2>"
        )
        summary = f"<p class='group-summary'>{html.escape(group['summary'])}</p>" if group.get("summary") else ""
        body = f"{summary}<div class='cards'>{''.join(cards)}</div>"
        if group.get("collapsed"):
            page.append(
                f"<section class='group' id='g-{group['id']}'><details class='collapsed'><summary>{heading}</summary>{body}</details></section>"
            )
        else:
            page.append(f"<section class='group' id='g-{group['id']}'>{heading}{body}</section>")
    page.append("<section class='group' id='changes'><h2>Detected changes</h2>")
    page.append(_changes_table(analysis, repository, labels, titles))
    page.append(
        f"</section><p class='generated'>Generated {html.escape(stamp)} from the nightly ledger on the <code>nightly-data</code> "
        f"branch. The data behind every chart is <a href='analysis.json'>analysis.json</a>. No script runs on this page "
        f"and it requests nothing from another site.</p></main>"
    )
    page.append(site_footer(year))
    page.append("</body></html>")
    return "\n".join(page)


def write_site(
    analysis: Mapping[str, Any],
    out: Path,
    *,
    repository: str | None = None,
    generated: str | None = None,
    manifest: Mapping[str, Any] | None = None,
) -> None:
    """Write index.html, analysis.json and a .nojekyll marker into a directory, replacing nothing else."""
    out.mkdir(parents=True, exist_ok=True)
    text = render(analysis, repository=repository, generated=generated, manifest=manifest)
    (out / "index.html").write_text(text, encoding="utf-8")
    (out / "analysis.json").write_text(json.dumps(analysis, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    (out / ".nojekyll").write_text("", encoding="utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render the nightly dashboard.")
    parser.add_argument("--analysis", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--repository", help="OWNER/NAME, for commit and tag links")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST, help="the workload manifest (dashboard.json)")
    args = parser.parse_args(argv)
    try:
        analysis = json.loads(args.analysis.read_text(encoding="utf-8"))
        manifest = load_manifest(args.manifest)
    except (OSError, json.JSONDecodeError, ManifestError) as error:
        print(f"nightly_dashboard.py: {error}", file=sys.stderr)
        return 2
    if args.repository and not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", args.repository):
        print("nightly_dashboard.py: --repository must be OWNER/NAME", file=sys.stderr)
        return 2
    write_site(analysis, args.out, repository=args.repository, manifest=manifest)
    print(f"wrote {args.out / 'index.html'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
