"""REST-311 HTTP acceptance harness. Run only in a granted timing slot; see its protocol."""
import argparse
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

COMMON = Path(__file__).resolve().parents[4] / "sirix-query/bench/common"
sys.path.insert(0, str(COMMON))
import bench_ledger
import timed_gate

SIZES = (100_000, 1_000_000, 10_000_000)


def statistics_for(rounds, labels):
    """Compare every later arm with the first in the very same admitted round."""
    for number, row in enumerate(rounds, 1):
        if set(row) != set(labels):
            raise ValueError(f"round {number} requires exactly {labels}")
    return [timed_gate.difference_and_threshold(
        timed_gate.log_ratios([(row[labels[0]], row[label]) for row in rounds])
    ) for label in labels[1:]]


def should_stop(rounds, labels):
    if len(rounds) < timed_gate.MIN_PAIRS:
        return False
    pairs = statistics_for(rounds, labels)
    return len(rounds) == timed_gate.MAX_PAIRS or all(t <= timed_gate.STOP_PRECISION for _, t in pairs)


def scaling_verdict(rounds):
    if not timed_gate.MIN_PAIRS <= len(rounds) <= timed_gate.MAX_PAIRS:
        raise ValueError("F2 requires 10 through 20 accepted rounds")
    if any(should_stop(rounds[:n], SIZES) for n in range(10, len(rounds))) or not should_stop(rounds, SIZES):
        raise ValueError("F2 did not end at its first joint stop point")
    return [("fail" if d - math.log(2) > threshold else
             "unstable" if threshold > timed_gate.FLOOR else "pass")
            for d, threshold in statistics_for(rounds, SIZES)]


def preferred_source(difference, threshold):
    """REST-311.3 takes computed as a and accumulated as b."""
    if timed_gate.classify(difference, threshold) == timed_gate.IMPROVEMENT:
        return "accumulated"
    return "computed"


def measurement(case, record_timing):
    """One foreground server process, one measured GET, consume the whole body before stopping the clock."""
    process = subprocess.Popen(case["argv"], cwd=case.get("cwd"))
    try:
        deadline = time.monotonic() + 120
        while process.poll() is None:
            try:
                with urlopen(case["origin"] + "/health", timeout=2) as ready:
                    if ready.status == 200:
                        break
            except (URLError, TimeoutError):
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError("fresh server never became ready")
            time.sleep(0.1)
        if process.poll() is not None:
            raise RuntimeError("fresh server exited before measurement")
        query = urlencode({"format": "tree", "changeBudget": 5000, "runMin": 8,
                           "first-revision": case["old"], "second-revision": case["new"]})
        uri = case["origin"] + case["resource"] + "/diff?" + query
        elapsed_ms = None
        start = time.perf_counter_ns()
        try:
            with urlopen(uri, timeout=300) as response:
                payload = response.read()
                elapsed_ms = (time.perf_counter_ns() - start) / 1e6
                source = response.headers.get("Sirix-Diff-Source")
        finally:
            record_timing(elapsed_ms if elapsed_ms is not None else (time.perf_counter_ns() - start) / 1e6)
        if source != case["source"]:
            raise ValueError(f"{uri} returned {source}, expected {case['source']}")
        diff = json.loads(payload)
        if (diff["old-revision"], diff["new-revision"]) != (case["old"], case["new"]):
            raise ValueError("wrong revision pair")
        if "counts" in case and diff["totalChangeCounts"] != case["counts"]:
            raise ValueError("fixture change counts differ from the plan")
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def run_series(plan, run_dir, ledger, family, name, cases):
    labels = tuple(cases)
    accepted = []
    attempt = 0
    while True:
        attempt += 1
        row = {}
        order = labels if attempt % 2 else labels[::-1]
        # The admission probe inspects external load only. A nonzero exit rejects the whole round.
        admit = False
        reject_reason = "round interrupted before admission completed"
        try:
            quiet_before = subprocess.run(plan["admit"], check=False).returncode == 0
            for label in order:
                measurement(cases[label], lambda elapsed: row.__setitem__(label, elapsed))
            quiet_after = subprocess.run(plan["admit"], check=False).returncode == 0
            admit = quiet_before and quiet_after
            reject_reason = "outside-load admission probe rejected the round"
        finally:
            for position, label in enumerate(order, 1):
                if label not in row:
                    continue
                entry = dict(benchmark="DiffRead" + family, arm="head", metric="http", unit="ms",
                             params=dict(series=name, case=str(label), round=str(attempt),
                                         order=str(position), source=cases[label]["source"]),
                             pair=None, position=None, process=(attempt - 1) * len(order) + position,
                             value=row[label], accepted=admit)
                if not admit:
                    entry["reject_reason"] = reject_reason
                bench_ledger.record(run_dir, [entry])
            if row:
                bench_ledger.commit(run_dir, ledger)
        if admit:
            accepted.append(row)
        if family == "F1" and len(accepted) == 10:
            medians = {arm: statistics.median(r[arm] for r in accepted) for arm in labels}
            return {"median_ms": medians, "pass": all(value <= 200 for value in medians.values())}
        if family != "F1" and should_stop(accepted, labels):
            if family == "F2":
                return scaling_verdict(accepted)
            d, threshold = statistics_for(accepted, labels)[0]
            return {"preferred": preferred_source(d, threshold),
                    "difference": d, "threshold": threshold}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("run_directory", type=Path)
    parser.add_argument("ledger", type=Path)
    args = parser.parse_args()
    plan = json.loads(args.plan.read_text())
    run_dir, ledger = args.run_directory, args.ledger
    # One physical build, multiple fixture/source cases; one ledger row per fresh process.
    bench_ledger.begin(run_dir, tier="control", kit="diff-read", arm_specs=[plan["head"]],
                      ledger=ledger, data=Path(plan["data"]))
    def run(family, series, cases):
        return run_series(plan, run_dir, ledger, family, series, cases)

    f1 = plan["F1"]
    for source in ("recorded", "computed"):
        case = f1[source]
        if case["source"] != source or case["new"] != case["old"] + 1:
            raise ValueError("F1 requires a consecutive pair for each source")
        case["counts"] = dict(updated=2000, inserted=1500, deleted=1500, replaced=0)
    report = {"F1": run("F1", "hashed", {source: f1[source] for source in ("recorded", "computed")}), "F2": {}}
    for series, source in (("hash-counts-recorded", "recorded"), ("hash-counts-computed", "computed"),
                           ("nohash-counts-recorded", "recorded"), ("nohash-nocounts-recorded", "recorded")):
        cases = {size: plan["F2"][series][str(size)] for size in SIZES}
        for case in cases.values():
            if case["source"] != source:
                raise ValueError(f"wrong source in {series}")
            case["counts"] = dict(updated=10, inserted=0, deleted=0, replaced=0)
        report["F2"][series] = run("F2", series, cases)
    report["crossover"] = None
    report["spans"] = {}
    for count in sorted(map(int, plan["spans"])):
        cases = plan["spans"][str(count)]
        for source in ("accumulated", "computed"):
            if cases[source]["source"] != source:
                raise ValueError(f"wrong crossover source for count {count}")
        verdict = run("Crossover", str(count), {s: cases[s] for s in ("computed", "accumulated")})
        report["spans"][count] = verdict
        if verdict["preferred"] == "computed" and report["crossover"] is None:
            report["crossover"] = count
    print(json.dumps(report, indent=2))
    if not report["F1"]["pass"] or any("fail" in v for v in report["F2"].values()):
        return 1
    return 2 if any("unstable" in v for v in report["F2"].values()) else 0


if __name__ == "__main__":
    sys.exit(main())
