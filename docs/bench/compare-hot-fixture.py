#!/usr/bin/env python3
"""Local allocation-only A/B experiment using the repository's CONV-302/304 commands and importer."""
from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile

BENCHMARKS = ("pointGetHotKeys", "pointGet", "lowerBoundSeek")
PREFIX = "HotInMemoryReadBenchmark."
CORPUS = Path("bundles/sirix-core/src/test/resources/json/movies.json")


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write(path: Path, obj: object) -> None:
    path.write_text(json.dumps(obj, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def git(repo: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True)


def metadata(repo: Path, output: Path, label: str) -> dict:
    jars = list(repo.glob("bundles/sirix-benchmarks/build/libs/*-jmh.jar"))
    if len(jars) != 1:
        raise ValueError(f"{repo}: expected exactly one built *-jmh.jar, got {jars}")
    diff = git(repo, "diff", "--binary", "HEAD")
    (output / f"{label}.diff").write_text(diff, encoding="utf-8")
    return {"checkout": str(repo), "commit": git(repo, "rev-parse", "HEAD").strip(),
            "status": git(repo, "status", "--short"), "jar": str(jars[0]),
            "jar_sha256": digest(jars[0]), "corpus_sha256": digest(repo / CORPUS)}


def checked_result(doc: list, benchmark: str, batch: int, iterations: int,
                   warmup_batch: int, expected_jdk: str | None, ledger) -> dict:
    if len(doc) != 1:
        raise ValueError("expected exactly one benchmark result")
    r = doc[0]
    expected = {"benchmark": "io.sirix.benchmark." + PREFIX + benchmark, "mode": "ss",
                "forks": 1, "threads": 1, "jmhVersion": "1.37",
                "measurementBatchSize": batch, "measurementIterations": iterations,
                "warmupIterations": 2, "warmupBatchSize": warmup_batch}
    if expected_jdk:
        expected["jdkVersion"] = expected_jdk
        expected["vmVersion"] = expected_jdk + "+2-LTS"
    for key, value in expected.items():
        if r.get(key) != value:
            raise ValueError(f"{key}: expected {value!r}, got {r.get(key)!r}")
    if r.get("params"):
        raise ValueError("unexpected JMH parameters")
    gc = r["secondaryMetrics"]
    if gc["gc.count"]["score"] != 0:
        raise ValueError("unexpected GC in Epsilon allocation leg")
    source = gc["gc.alloc.rate.norm"]
    if source["scoreUnit"] != "B/op" or len(source["rawData"]) != 1:
        raise ValueError("unexpected allocation unit or fork count")
    values = source["rawData"][0]
    if len(values) != iterations or any(not math.isfinite(x) or x < 0 for x in values):
        raise ValueError("invalid iteration samples")
    rows = ledger.jmh_rows(doc, arm=ledger.HEAD, pair=None, position=None, process=1,
                           allocation_leg=True, source="local experiment")
    overall = rows[0]["value"]
    if not math.isclose(overall, statistics.mean(values)/batch, rel_tol=1e-10):
        raise ValueError("JMH score does not equal mean of allocation iterations")
    return {"alloc_bytes_per_op": overall, "iterations_bop": [x / batch for x in values],
            "jdk": r["jdkVersion"], "vm": r["vmVersion"], "jvmArgs": r["jvmArgs"]}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--a", type=Path, required=True, help="baseline worktree (already built)")
    p.add_argument("--b", type=Path, required=True, help="candidate worktree (already built)")
    p.add_argument("--java", type=Path, required=True, help="absolute JDK 25 java executable")
    p.add_argument("--out", type=Path, required=True, help="new local directory")
    p.add_argument("--managed", choices=("a", "b", "both", "none"), default="none",
                   help="only set for worktrees containing the proposed Java fix")
    p.add_argument("--benchmark", action="append", choices=BENCHMARKS)
    p.add_argument("--processes", type=int, default=10)
    p.add_argument("--batch", type=int, default=100000)
    p.add_argument("--iterations", type=int, default=3)
    p.add_argument("--warmup-batch", type=int, default=1)
    p.add_argument("--other-jdk", action="store_true", help="diagnostic only: permit other JDK 25 builds")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    if args.processes < 10 or min(args.batch, args.iterations, args.warmup_batch) < 1:
        p.error("at least 10 processes per arm; positive batch/iteration counts required")
    if len(set(args.benchmark or BENCHMARKS)) != len(args.benchmark or BENCHMARKS):
        p.error("duplicate benchmark")
    for secret in ("JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS", "JDK_JAVA_OPTIONS"):
        if os.environ.get(secret):
            p.error(f"unset {secret} before measurement to avoid hidden JVM arguments")
    a, b, java = args.a.resolve(), args.b.resolve(), args.java.resolve()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    protocol = a / "bundles/sirix-query/bench/nightly"
    sys.path.insert(0, str(protocol))
    import nightly_run
    import bench_ledger
    import timed_gate
    manifest = nightly_run.load_manifest(protocol / "benchmarks.json")
    assert manifest.allocation_warmup_iterations == 2 and manifest.allocation_heap == "3g"
    manifest = dataclasses.replace(manifest, allocation_iterations=args.iterations)
    arms = {"a": metadata(a, out, "a"), "b": metadata(b, out, "b")}
    if arms["a"]["corpus_sha256"] != arms["b"]["corpus_sha256"]:
        raise ValueError("corpus differs across arms")
    java_version = subprocess.check_output([str(java), "-version"], stderr=subprocess.STDOUT, text=True)
    if not args.other_jdk and "Temurin-25.0.5.1+2" not in java_version:
        raise ValueError(f"expected original Temurin 25.0.5.1+2, got {java_version}")
    if args.other_jdk and not re.search(r'version "25(?:[."]|\b)', java_version):
        raise ValueError("the repository requires Java 25")
    write(out / "plan.json", {"arms": arms, "java": java_version, "processes": args.processes,
          "benchmarks": args.benchmark or list(BENCHMARKS), "batch": args.batch,
          "iterations": args.iterations, "warmup_batch": args.warmup_batch,
          "managed": args.managed, "order": "AB / BA alternating, one fresh process per arm",
          "admission": "all successful validated processes; abort without verdict on any failure",
          "diagnostic": args.other_jdk or (args.batch,args.iterations,args.warmup_batch)!=(100000,3,1),
          "note": "local investigation only; no synthetic nightly or hosted conditions"})
    write(out / "environment.json", bench_ledger.capture_environment(data=a / CORPUS,
                                                                     javas={"a": str(java),"b":str(java)}))
    results: dict[str, dict[str, list]] = {}
    for trial in range(1, args.processes+1):
        for name in args.benchmark or BENCHMARKS:
            entry, = [e for e in manifest.entries if e.benchmark == PREFIX + name and not e.params]
            entry = dataclasses.replace(entry, batch=args.batch)
            results.setdefault(name, {"a": [], "b": []})
            for label in ("ab" if trial % 2 else "ba"):
                repo = a if label == "a" else b
                path = out / f"{trial:02d}-{name}-{label}.json"
                log = path.with_suffix(".log")
                # Isolate all arms' temporary files, including the original leaking baseline.
                # Root is disposed only after launcher (and its fork) exits.
                with tempfile.TemporaryDirectory(prefix="sirix-ab-") as root:
                    if not re.fullmatch(r"[/A-Za-z0-9_.-]+", root):
                        raise ValueError("temporary path must be a plain JVM argument")
                    command = nightly_run.allocation_command(manifest, entry, str(java),
                                                              Path(arms[label]["jar"]), path)
                    command.insert(1, f"-Djava.io.tmpdir={root}")
                    command += ["-foe", "true"]
                    if args.warmup_batch != 1:
                        command += ["-wbs", str(args.warmup_batch)]
                    index = command.index("-jvmArgs") + 1
                    command[index] += f" -Djava.io.tmpdir={root}"
                    if args.managed in (label, "both"):
                        command[index] += f" -Dsirix.bench.hotManagedTempDir={root}"
                    write(path.with_suffix(".command.json"), {"cwd": str(repo), "argv": command})
                    print(f"{trial:02d}/{args.processes} {name} {label}", flush=True)
                    if args.dry_run:
                        continue
                    with log.open("wb") as stream:
                        subprocess.run(command, cwd=repo, stdout=stream, stderr=subprocess.STDOUT, check=True)
                    doc = json.loads(path.read_text())
                    if len(doc) != 1 or doc[0].get("jvmArgs") != command[index].split():
                        raise ValueError("actual fork JVM arguments differ from the recorded command")
                    result = checked_result(doc, name, args.batch, args.iterations,
                                            args.warmup_batch, None if args.other_jdk else "25.0.5.1", bench_ledger)
                results[name][label].append(result)  # admission only after parent cleanup
    if args.dry_run:
        return
    summary = {}
    for name, pair in results.items():
        stats = {}
        for label, rows in pair.items():
            samples = [r["alloc_bytes_per_op"] for r in rows]
            stats[label] = {"n": len(samples), "median": timed_gate.allocation_median(samples),
                            "min": min(samples), "max": max(samples),
                            "iteration_medians": [statistics.median(r["iterations_bop"][idx] for r in rows)
                                                  for idx in range(args.iterations)]}
        delta = stats["b"]["median"]-stats["a"]["median"]
        stats["delta_bop"] = delta
        stats["delta_rounded_bop"] = round(delta)
        stats["delta_percent"] = 100*delta/stats["a"]["median"] if stats["a"]["median"] > 0 else None
        stats["allocation_check_passes_CONV_302"] = round(delta) <= 0
        stats["last_iteration_extra_bytes"] = (stats["b"]["iteration_medians"][-1]
                                                - stats["a"]["iteration_medians"][-1])*args.batch
        summary[name] = stats
    write(out / "summary.json", summary)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
