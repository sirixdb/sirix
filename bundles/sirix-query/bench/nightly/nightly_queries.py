#!/usr/bin/env python3
"""The query legs of the nightly benchmark tier (spec/CONV-conventions.md, CONV-305 Query legs).

A query leg runs whole benchmark queries, JSONBench's or ClickBench's, through the kit's own runner in
a fresh JVM against a store that was loaded before the night, and turns what the runner's probe wrote
(`--probe FILE`, one line per try: wall-clock time, process CPU time and the bytes all threads
allocated) into ledger rows, one series per query:

    alloc_bytes_per_op   bytes allocated by all threads in the last try   judged, pooled over the CPU
                         of the allocation leg                            classes
    cpu_ns_per_op        process CPU time of the fastest later try of the informational
                         timed leg
    ns_per_op            wall-clock time of the fastest later try of the  informational
                         timed leg

One operation is one execution of the query. Every leg also writes the query's answer, and the answer
is compared with the reference committed beside the set (`references/`); a query whose answer differs
or is missing has its rows of that process recorded as rejected, with the reason.

The recorder (`nightly_run.py`) calls this module for the legs. Before the night, `prepare` builds the
stores the legs read, one per kit, from the set's `source` of each leg:

    nightly_queries.py prepare --jar JAR --java JAVA --data DIR --stores DIR [--manifest FILE]

JSONBench's source is a corpus tier (`1m`): the cleaned corpus in DIR is used when its SHA-256 is the one
pinned below, and otherwise fetched with the kit's `download-data.sh` and `clean-corpus.py`; a corpus whose
checksum still differs is refused, because the references were computed from that exact file. ClickBench's
source is the loader's synthetic generator (`generate:ROWS:SEED`), deterministic by its seed. Each store is
loaded into a fresh directory `STORES/<kit>`.

Exit status of `prepare`: 0 every store is loaded, 1 a store could not be prepared (each is named), 2
invalid input. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any, Callable, Mapping, Sequence

KITS = {
    # kit: (its runner's main class, the file of a query's answer, the file of its reference answer)
    "jsonbench": ("io.sirix.query.bench.jsonbench.JsonBenchRunMain", "q{index}.jsonl", "q{index}.tsv"),
    "clickbench": ("io.sirix.query.bench.clickbench.ClickBenchRunMain", "q{index:02d}.jsonl", "q{index:02d}.jsonl"),
}
LOADERS = {
    "jsonbench": "io.sirix.query.bench.jsonbench.JsonBenchLoadMain",
    "clickbench": "io.sirix.query.bench.clickbench.ClickBenchLoadMain",
}
# The cleaned JSONBench corpus of a tier, as clean-corpus.py writes it, and its SHA-256: the references of
# the set were computed from exactly this file (references/README.md).
CORPUS_FILE = "bluesky-{tier}-clean.ndjson"
CORPUS_SHA256 = {"1m": "7beb29f6c036fe784754ff34d68d1f216c6cc89de12155da06f725bdf5c8536e"}
KIT_DIRECTORY = Path(__file__).resolve().parent.parent
_SOURCES = {"jsonbench": re.compile(r"^(?:" + "|".join(CORPUS_SHA256) + r")$"), "clickbench": re.compile(r"^generate:[1-9][0-9]*:[0-9]+$")}
QUERY_RANGES = {"jsonbench": range(1, 6), "clickbench": range(0, 43)}
LEGS = ("timed", "alloc")
# What a query JVM needs besides the heap, as the kits' own Gradle tasks give it.
QUERY_JVM_ARGS = (
    "--add-modules=jdk.incubator.vector",
    "--enable-preview",
    "--enable-native-access=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
)
# The allocation leg measures as CONV-302 does: escape analysis off, the Graal JIT off (HotSpot C2) and a
# collector that never collects, so that what is allocated does not depend on which methods the JIT
# happened to compile by the last try or on when a collection ran. Everything the process allocates must
# therefore fit the leg's heap (a JSONBench process of the shipped set allocates about 0.3 GB, a ClickBench
# process about 1.1 GB, of 4 GB).
ALLOCATION_LEG_JVM_ARGS = (
    "-XX:+IgnoreUnrecognizedVMOptions",
    "-XX:+UnlockExperimentalVMOptions",
    "-XX:+UseEpsilonGC",
    "-XX:-DoEscapeAnalysis",
    "-XX:-UseJVMCICompiler",
)
ALLOCATION_METRIC = "alloc_bytes_per_op"
CPU_METRIC = "cpu_ns_per_op"
WALL_METRIC = "ns_per_op"
REFERENCES = Path(__file__).resolve().with_name("references")
COMPARE_TOOLS = {
    "jsonbench": Path(__file__).resolve().parent.parent / "jsonbench" / "compare-results.py",
    "clickbench": Path(__file__).resolve().parent.parent / "clickbench" / "compare-results.py",
}

_BENCHMARK = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")
_VALUE = re.compile(r"^[A-Za-z0-9_.+-]+$")
_HEAP = re.compile(r"^[1-9][0-9]*[mMgG]$")
_REFERENCE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_PROBE_FIELDS = ("query", "try", "wall_ns", "cpu_ns", "alloc_bytes")


class QueryError(ValueError):
    """A query leg's manifest entry, its runner's probe or its answers cannot be used."""


@dataclass(frozen=True)
class QueryEntry:
    """One query leg of the set: a kit's runner over one stored dataset, its queries and its tries."""

    benchmark: str  # the name the ledger records for every query of the leg, such as JsonBench.query
    kit: str  # jsonbench or clickbench
    params: tuple[tuple[str, str], ...]  # the dataset's identity; each query's series adds `query`
    queries: tuple[int, ...]
    tries: int
    threads: int  # the runner's query threads; part of every series' parameters
    heap: str
    source: str  # what `prepare` loads: a JSONBench corpus tier, or ClickBench's generate:ROWS:SEED
    reference: str  # the directory under references/ that holds the answers
    group: str

    @property
    def main_class(self) -> str:
        return KITS[self.kit][0]

    def query_name(self, index: int) -> str:
        """The `query` parameter of a query's series: q1 for JSONBench, q07 for ClickBench (zero-based)."""
        return f"q{index:02d}" if self.kit == "clickbench" else f"q{index}"

    def series_params(self, index: int) -> dict[str, str]:
        return {**dict(self.params), "query": self.query_name(index), "threads": str(self.threads)}

    @property
    def series(self) -> int:
        """The ledger series one process of this leg contributes: allocation, CPU and wall-clock time per query."""
        return 3 * len(self.queries)


def parse_entry(raw: Any, groups: Sequence[str]) -> QueryEntry:
    """A query leg of the manifest, refused when anything in it is unsafe to pass to a command line."""
    if not isinstance(raw, dict):
        raise QueryError(f"manifest: a query leg is an object, got {raw!r}")
    name = raw.get("benchmark")
    if not isinstance(name, str) or not _BENCHMARK.match(name):
        raise QueryError(f"manifest: a query leg names Kit.query, got {name!r}")
    kit = raw.get("kit")
    if kit not in KITS:
        raise QueryError(f"manifest: {name}: 'kit' is one of {', '.join(KITS)}, got {kit!r}")
    params = raw.get("params")
    if (
        not isinstance(params, dict)
        or not params
        or "query" in params
        or "threads" in params
        or not all(isinstance(k, str) and _VALUE.match(k) and isinstance(v, str) and _VALUE.match(v) for k, v in params.items())
    ):
        raise QueryError(f"manifest: {name}: 'params' names the dataset by plain values, not 'query' or 'threads'")
    queries = raw.get("queries")
    if (
        not isinstance(queries, list)
        or not queries
        or not all(isinstance(q, int) and not isinstance(q, bool) and q in QUERY_RANGES[kit] for q in queries)
        or len(set(queries)) != len(queries)
    ):
        bounds = QUERY_RANGES[kit]
        raise QueryError(
            f"manifest: {name}: 'queries' lists distinct query indexes {bounds.start}..{bounds.stop - 1}, got {queries!r}"
        )
    tries = raw.get("tries")
    if isinstance(tries, bool) or not isinstance(tries, int) or tries < 2:
        raise QueryError(f"manifest: {name}: 'tries' is at least 2 (a first try and a later one), got {tries!r}")
    threads = raw.get("threads")
    if isinstance(threads, bool) or not isinstance(threads, int) or threads < 1:
        raise QueryError(f"manifest: {name}: 'threads' is a positive number of query threads, got {threads!r}")
    heap = raw.get("heap")
    if not isinstance(heap, str) or not _HEAP.match(heap):
        raise QueryError(f"manifest: {name}: 'heap' is a size such as 4g, got {heap!r}")
    source = raw.get("source")
    if not isinstance(source, str) or not _SOURCES[kit].match(source):
        raise QueryError(f"manifest: {name}: 'source' is not a {kit} source this module can load, got {source!r}")
    reference = raw.get("reference")
    if not isinstance(reference, str) or not _REFERENCE.match(reference):
        raise QueryError(f"manifest: {name}: 'reference' names a directory of references/, got {reference!r}")
    group = raw.get("group")
    if group not in groups:
        raise QueryError(f"manifest: {name}: 'group' is one of {', '.join(groups)}, got {group!r}")
    return QueryEntry(name, kit, tuple(sorted(params.items())), tuple(queries), tries, threads, heap, source, reference, group)


def _jvm(entry: QueryEntry) -> list[str]:
    return [*QUERY_JVM_ARGS, f"-Xmx{entry.heap}", f"-Dsirix.offheap.bytes={_bytes(entry.heap)}"]


def command(entry: QueryEntry, leg: str, *, java: str, jar: Path, store: Path, dump: Path, probe: Path) -> list[str]:
    """One fresh query JVM of a leg: the kit's runner over the store, every query `tries` times."""
    if leg not in LEGS:
        raise QueryError(f"a query leg is one of {', '.join(LEGS)}, got {leg!r}")
    jvm = _jvm(entry)
    if leg == "alloc":
        jvm += ALLOCATION_LEG_JVM_ARGS
    return [
        java, *jvm, "-cp", str(jar), entry.main_class, str(store),
        "--tries", str(entry.tries),
        "--queries", ",".join(str(index) for index in entry.queries),
        "--threads", str(entry.threads),
        "--dump", str(dump),
        "--probe", str(probe),
    ]  # fmt: skip


def _bytes(size: str) -> int:
    """A heap size such as 4g in bytes; the store's off-heap page pool is given the same size."""
    return int(size[:-1]) << (30 if size[-1] in "gG" else 20)


def read_probe(path: Path, entry: QueryEntry) -> dict[int, list[dict[str, int]]]:
    """The tries of every query the probe recorded, in try order; refused when a line is malformed."""
    tries: dict[int, list[dict[str, int]]] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError as error:
        raise QueryError(f"{path.name}: {error.strerror or type(error).__name__}") from error
    for number, line in enumerate(lines, start=1):
        try:
            record = json.loads(line)
        except json.JSONDecodeError as error:
            raise QueryError(f"{path.name}:{number}: not JSON: {error.msg}") from error
        if (
            not isinstance(record, dict)
            or sorted(record) != sorted(_PROBE_FIELDS)
            or not all(isinstance(record[f], int) and not isinstance(record[f], bool) and record[f] >= 0 for f in _PROBE_FIELDS)
        ):
            raise QueryError(f"{path.name}:{number}: a probe line holds {', '.join(_PROBE_FIELDS)} as whole numbers")
        query = record["query"]
        if query not in entry.queries:
            raise QueryError(f"{path.name}:{number}: query {query} is not one of the leg's {list(entry.queries)}")
        seen = tries.setdefault(query, [])
        if record["try"] != len(seen) + 1:
            raise QueryError(f"{path.name}:{number}: q{query} try {record['try']} follows {len(seen)} tries")
        seen.append(record)
    return tries


def rows(
    entry: QueryEntry, leg: str, tries: Mapping[int, Sequence[Mapping[str, int]]], rejected: Mapping[int, str], process: int
) -> tuple[list[dict[str, Any]], list[str]]:
    """The ledger rows of one leg of one process, and what it could not record.

    A query is recorded only when all its tries ran. The allocation leg yields the allocation of the last
    try, when every page and compiled method the query needs exists already; the timed leg yields the
    fastest later try's CPU and wall-clock time, with the spread of the later tries. A query in
    `rejected` (its answer was wrong) is recorded with that reason and not accepted.
    """
    if leg not in LEGS:
        raise QueryError(f"a query leg is one of {', '.join(LEGS)}, got {leg!r}")
    out: list[dict[str, Any]] = []
    missing: list[str] = []
    for index in entry.queries:
        name = f"{entry.benchmark}{{query={entry.query_name(index)}}} {leg}"
        runs = tries.get(index, [])
        if len(runs) != entry.tries:
            missing.append(f"{name}: {len(runs)} of {entry.tries} tries ran")
            continue
        base: dict[str, Any] = {
            "benchmark": entry.benchmark,
            "params": entry.series_params(index),
            "arm": "head",
            "pair": None,
            "position": None,
            "process": process,
            "accepted": index not in rejected,
        }
        if index in rejected:
            base["reject_reason"] = rejected[index]
        if leg == "alloc":
            out.append({**base, "metric": ALLOCATION_METRIC, "unit": "B/op", "value": runs[-1]["alloc_bytes"]})
            continue
        later = runs[1:]
        for metric, field in ((CPU_METRIC, "cpu_ns"), (WALL_METRIC, "wall_ns")):
            values = [run[field] for run in later]
            if min(values) <= 0:
                missing.append(f"{name}: {metric} is below the timer's resolution")
                continue
            samples = {"count": len(values), "min": min(values), "max": max(values)}
            out.append({**base, "metric": metric, "unit": "ns/op", "value": min(values), "samples": samples})
    return out, missing


def _load_tool(kit: str) -> ModuleType:
    """The kit's own differential tool, imported from its file (its name holds a hyphen)."""
    path = COMPARE_TOOLS[kit]
    spec = importlib.util.spec_from_file_location(f"{kit}_compare_results", path)
    if spec is None or spec.loader is None:
        raise QueryError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check_answers(entry: QueryEntry, dump: Path, references: Path = REFERENCES) -> dict[int, str]:
    """The queries whose answer in `dump` is missing or differs from the committed reference, with why.

    The comparison is the kit's own differential (`compare-results.py`): JSONBench's against ClickHouse's
    answers as TSV, ClickBench's against DuckDB's canonical rows, each accepting exactly the row orders
    SQL leaves free.
    """
    reference = references / entry.reference
    tool = _load_tool(entry.kit)
    wrong: dict[int, str] = {}
    shapes = tool.read_query_shapes(COMPARE_TOOLS["clickbench"].with_name("queries.sql")) if entry.kit == "clickbench" else None
    for index in entry.queries:
        ours_path = dump / KITS[entry.kit][1].format(index=index)
        theirs_path = reference / KITS[entry.kit][2].format(index=index)
        if not theirs_path.is_file():
            raise QueryError(f"no reference answer {theirs_path}")
        if not ours_path.is_file():
            wrong[index] = f"{entry.query_name(index)}: no answer was written"
            continue
        try:
            if entry.kit == "jsonbench":
                spec = tool.SPECS[index]
                problems = tool.compare(spec, tool.read_dump(ours_path, spec), tool.read_reference(theirs_path, spec), False)
            else:
                verdict = tool.judge(
                    index, tool.read_jsonl(ours_path), tool.read_jsonl(theirs_path), shapes[index], ("sirix", "reference"), None, None
                )
                problems = [] if verdict.status in (tool.MATCH, tool.TIE) else [f"{verdict.status}: {verdict.detail}"]
        except (OSError, ValueError, json.JSONDecodeError) as error:
            problems = [f"unreadable answer: {error}"]
        if problems:
            wrong[index] = f"{entry.query_name(index)}: the answer differs from the reference ({problems[0]})"
    return wrong


Execute = Callable[[Sequence[str], Path], int]


def execute_process(command: Sequence[str], log: Path) -> int:
    """Run a command with its output in a log file; the return code, or 124 when it cannot start."""
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("wb") as sink:
        try:
            return subprocess.run(list(command), stdout=sink, stderr=subprocess.STDOUT, check=False).returncode
        except OSError as error:
            sink.write(f"cannot start {command[0]}: {error}\n".encode())
            return 124


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def corpus(tier: str, data: Path, execute: Execute = execute_process) -> Path:
    """The cleaned JSONBench corpus of a tier in `data`, fetched and cleaned unless it is there and intact."""
    path = data / CORPUS_FILE.format(tier=tier)
    expected = CORPUS_SHA256[tier]
    if path.is_file() and sha256(path) == expected:
        return path
    steps = (
        ["bash", str(KIT_DIRECTORY / "jsonbench" / "download-data.sh"), tier, str(data)],
        [sys.executable, str(KIT_DIRECTORY / "jsonbench" / "clean-corpus.py"), str(data), tier],
    )
    for step, argv in zip(("download", "clean"), steps):
        code = execute(argv, data / f"corpus-{step}.log")
        if code != 0:
            raise QueryError(f"the {tier} corpus could not be prepared: {step} exited {code} (log {data / f'corpus-{step}.log'})")
    if not path.is_file():
        raise QueryError(f"the {tier} corpus was not written to {path}")
    actual = sha256(path)
    if actual != expected:
        raise QueryError(f"{path} has SHA-256 {actual}, not the {expected} the references were computed from")
    return path


def load_command(entry: QueryEntry, *, java: str, jar: Path, store: Path, source: str) -> list[str]:
    """The kit's loader building a store from a corpus file or ClickBench's generator."""
    return [java, *_jvm(entry), "-cp", str(jar), LOADERS[entry.kit], str(store), source]


def prepare(
    entries: Sequence[QueryEntry], *, java: str, jar: Path, data: Path, stores: Path, execute: Execute = execute_process
) -> list[str]:
    """Load the store of every kit the legs read into `stores/<kit>`; what could not be prepared, each named.

    One kit's failure leaves the other kits' stores: the recorder records the legs it can.
    """
    failures: list[str] = []
    done: set[tuple[str, str]] = set()
    data.mkdir(parents=True, exist_ok=True)
    for entry in entries:
        if (entry.kit, entry.source) in done:
            continue
        if any(kit == entry.kit for kit, _source in done):
            failures.append(f"{entry.benchmark}: a second {entry.kit} source {entry.source!r}; one store per kit")
            continue
        done.add((entry.kit, entry.source))
        store = stores / entry.kit
        if store.exists():
            failures.append(f"{entry.benchmark}: {store} exists; a store is loaded into a fresh directory")
            continue
        try:
            source = str(corpus(entry.source, data, execute)) if entry.kit == "jsonbench" else entry.source
        except (QueryError, OSError) as error:
            failures.append(f"{entry.benchmark}: {error}")
            continue
        code = execute(load_command(entry, java=java, jar=jar, store=store, source=source), stores / f"{entry.kit}-load.log")
        if code != 0:
            failures.append(f"{entry.benchmark}: the {entry.kit} load exited {code} (log {stores / f'{entry.kit}-load.log'})")
    return failures


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Prepare the stores of the nightly query legs.")
    commands = parser.add_subparsers(dest="command", required=True)
    preparing = commands.add_parser("prepare", help="load the store of every kit the set's query legs read")
    preparing.add_argument("--jar", required=True, type=Path, help="the :sirix-benchmarks JMH jar, which holds the kits")
    preparing.add_argument("--java", required=True, help="the java launcher")
    preparing.add_argument("--data", required=True, type=Path, help="where the JSONBench corpus is kept between nights")
    preparing.add_argument("--stores", required=True, type=Path, help="a directory for the stores, one per kit")
    preparing.add_argument("--manifest", type=Path, default=Path(__file__).resolve().with_name("benchmarks.json"))
    args = parser.parse_args(argv)
    import nightly_run  # the recorder parses the whole set; it imports this module, so not at the top

    try:
        entries = nightly_run.load_manifest(args.manifest).queries
    except nightly_run.RunError as error:
        print(f"nightly_queries.py: {error}", file=sys.stderr)
        return 2
    failures = prepare(entries, java=args.java, jar=args.jar, data=args.data, stores=args.stores)
    for failure in failures:
        print(f"not prepared: {failure}", file=sys.stderr)
    if not failures:
        print(f"prepared the stores of {', '.join(sorted({entry.kit for entry in entries})) or 'no query leg'} in {args.stores}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
