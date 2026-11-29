#!/usr/bin/env python3
"""CI benchmark regression gate for `go test -bench=. -benchmem -count=N` output.

Compares two Go benchmark output files (baseline vs current), aggregates
repeated samples per benchmark by mean, and applies the gate rules from
docs/design/14-testing-strategy.md §5.3:

  - allocs/op mean increase > 5%   -> FAIL (exit 1, hard gate)
  - ns/op     mean increase > 10%  -> WARNING (exit 0, soft gate, human review)
  - benchmark missing in baseline  -> INFO (recorded only, exit 0)

Only plain mean comparison is performed; the full benchstat statistical
test (Mann-Whitney U) is intentionally NOT implemented here (see
docs/design/00-dev-plan M0-03 / global constraint G-09: no over-design).

Standard library only (re / statistics / argparse / sys).

Usage:
    python scripts/check_bench_regression.py --baseline old.txt --current new.txt
"""

import argparse
import re
import statistics
import sys

# ---------------------------------------------------------------------------
# Threshold constants
# Source: docs/design/14-testing-strategy.md §5.3 "门禁规则" (gate rules).
# Revision policy: docs/design/20-development-roadmap.md §7.2 -- if CI reports
#   consecutive false positives (statistical noise), sample size / thresholds
#   may be adjusted, and every adjustment MUST be recorded in the
#   "Revision History" block below.
# ---------------------------------------------------------------------------
ALLOCS_FAIL_THRESHOLD_PCT = 5.0   # allocs/op increase > 5%  -> FAIL
NS_OP_WARN_THRESHOLD_PCT = 10.0   # ns/op increase     > 10% -> WARNING

# Revision History:
#   - initial (M0-03): thresholds taken verbatim from 14-testing §5.3;
#     no revisions so far.
# ---------------------------------------------------------------------------

# Matches a Go benchmark result line, e.g.:
#   BenchmarkGet-12     1000000     1234.5 ns/op     512.0 B/op     4.0 allocs/op
BENCH_LINE_RE = re.compile(
    r"^(?P<name>Benchmark\S+)"
    r"\s+\d+"                                   # iteration count
    r"\s+(?P<ns>[\d.]+)\s+ns/op"
    r"(?:\s+(?P<bytes>[\d.]+)\s+B/op)?"
    r"(?:\s+(?P<allocs>[\d.]+)\s+allocs/op)?"
)

# GOMAXPROCS suffix (e.g. "-12") is stripped so that baseline/current runs
# with different parallelism settings still map to the same benchmark key.
PARALLELISM_SUFFIX_RE = re.compile(r"-\d+$")

VERDICT_FAIL = "FAIL"
VERDICT_WARNING = "WARNING"
VERDICT_INFO = "INFO"
VERDICT_OK = "OK"

# Severity order used to reduce per-metric verdicts into an overall verdict.
VERDICT_SEVERITY = {VERDICT_OK: 0, VERDICT_INFO: 1, VERDICT_WARNING: 2, VERDICT_FAIL: 3}


def ParseBenchFile(filePath):
    """Parse a Go benchmark output file and aggregate samples per benchmark.

    Args:
        filePath: Path to a `go test -bench=. -benchmem` output file.

    Returns:
        dict mapping benchmark name (parallelism suffix stripped) to
        {"nsOp": [float, ...], "allocsOp": [float, ...]} sample lists.

    Raises:
        OSError: If the file cannot be read.
    """
    results = {}
    with open(filePath, "r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            match = BENCH_LINE_RE.match(line.strip())
            if match is None:
                continue
            name = PARALLELISM_SUFFIX_RE.sub("", match.group("name"))
            entry = results.setdefault(name, {"nsOp": [], "allocsOp": []})
            entry["nsOp"].append(float(match.group("ns")))
            allocs = match.group("allocs")
            if allocs is not None:
                entry["allocsOp"].append(float(allocs))
    return results


def _computeChangePct(baselineMean, currentMean):
    """Compute relative increase of current over baseline, in percent.

    Returns:
        float percentage (may be negative for improvements), or float("inf")
        when baseline is 0 and current grew, or None when both are 0 or
        samples are unavailable.
    """
    if baselineMean is None or currentMean is None:
        return None
    if baselineMean == 0:
        return None if currentMean == 0 else float("inf")
    return (currentMean - baselineMean) / baselineMean * 100.0


def _judgeMetric(metricName, changePct):
    """Apply §5.3 gate rules to a single metric's change percentage.

    Args:
        metricName: "allocsOp" or "nsOp".
        changePct: Value from _computeChangePct (may be None / inf).

    Returns:
        One of VERDICT_OK / VERDICT_WARNING / VERDICT_FAIL.
    """
    if changePct is None:
        return VERDICT_OK
    if metricName == "allocsOp" and changePct > ALLOCS_FAIL_THRESHOLD_PCT:
        return VERDICT_FAIL
    if metricName == "nsOp" and changePct > NS_OP_WARN_THRESHOLD_PCT:
        return VERDICT_WARNING
    return VERDICT_OK


def _meanOrNone(samples):
    """Return statistics.fmean of samples, or None when the list is empty."""
    return statistics.fmean(samples) if samples else None


def _formatChange(changePct):
    """Format a change percentage for the report table."""
    if changePct is None:
        return "n/a"
    if changePct == float("inf"):
        return "+inf%"
    return "{:+.2f}%".format(changePct)


def CompareBenchmarks(baseline, current):
    """Compare parsed benchmark data and build report rows plus overall verdict.

    Args:
        baseline: Parsed results dict from ParseBenchFile.
        current: Parsed results dict from ParseBenchFile.

    Returns:
        Tuple (rows, overallVerdict) where rows is a list of dicts with keys
        name / metric / baseline / current / change / verdict, and
        overallVerdict is the most severe verdict across all rows.
    """
    rows = []
    overallVerdict = VERDICT_OK

    for name in sorted(set(baseline) | set(current)):
        baseEntry = baseline.get(name)
        curEntry = current.get(name)

        if baseEntry is None:
            # New benchmark (missing in baseline): record INFO only (§5.3).
            rows.append({
                "name": name,
                "metric": "-",
                "baseline": "missing",
                "current": "new",
                "change": "n/a",
                "verdict": VERDICT_INFO,
            })
            overallVerdict = max(overallVerdict, VERDICT_INFO,
                                 key=lambda v: VERDICT_SEVERITY[v])
            continue

        if curEntry is None:
            # Benchmark removed on current branch: not a regression, record INFO.
            rows.append({
                "name": name,
                "metric": "-",
                "baseline": "present",
                "current": "removed",
                "change": "n/a",
                "verdict": VERDICT_INFO,
            })
            overallVerdict = max(overallVerdict, VERDICT_INFO,
                                 key=lambda v: VERDICT_SEVERITY[v])
            continue

        for metricName, label in (("nsOp", "ns/op"), ("allocsOp", "allocs/op")):
            baselineMean = _meanOrNone(baseEntry[metricName])
            currentMean = _meanOrNone(curEntry[metricName])
            changePct = _computeChangePct(baselineMean, currentMean)
            verdict = _judgeMetric(metricName, changePct)
            rows.append({
                "name": name,
                "metric": label,
                "baseline": "{:.2f}".format(baselineMean) if baselineMean is not None else "n/a",
                "current": "{:.2f}".format(currentMean) if currentMean is not None else "n/a",
                "change": _formatChange(changePct),
                "verdict": verdict,
            })
            overallVerdict = max(overallVerdict, verdict,
                                 key=lambda v: VERDICT_SEVERITY[v])

    return rows, overallVerdict


def PrintReport(rows):
    """Print the per-benchmark comparison table to stdout."""
    headers = ("Benchmark", "Metric", "Baseline", "Current", "Change", "Verdict")
    widths = [
        max(len(headers[0]), *(len(r["name"]) for r in rows)) if rows else len(headers[0]),
        max(len(headers[1]), *(len(r["metric"]) for r in rows)) if rows else len(headers[1]),
        max(len(headers[2]), *(len(r["baseline"]) for r in rows)) if rows else len(headers[2]),
        max(len(headers[3]), *(len(r["current"]) for r in rows)) if rows else len(headers[3]),
        max(len(headers[4]), *(len(r["change"]) for r in rows)) if rows else len(headers[4]),
        len(headers[5]),
    ]
    lineFmt = "  ".join("{:<%d}" % w for w in widths)

    print(lineFmt.format(*headers))
    print(lineFmt.format(*("-" * w for w in widths)))
    for row in rows:
        print(lineFmt.format(
            row["name"], row["metric"], row["baseline"],
            row["current"], row["change"], row["verdict"],
        ))


def Main(argv=None):
    """CLI entry point.

    Returns:
        0 when no hard-gate regression is found (WARNING/INFO/OK),
        1 when any allocs/op regression exceeds ALLOCS_FAIL_THRESHOLD_PCT,
        2 on usage/input errors.
    """
    parser = argparse.ArgumentParser(
        description="Check Go benchmark output for performance regressions "
                    "(gate rules: docs/design/14-testing-strategy.md §5.3).",
    )
    parser.add_argument("--baseline", required=True,
                        help="Path to baseline `go test -bench` output file")
    parser.add_argument("--current", required=True,
                        help="Path to current `go test -bench` output file")
    args = parser.parse_args(argv)

    try:
        baseline = ParseBenchFile(args.baseline)
        current = ParseBenchFile(args.current)
    except OSError as exc:
        print("ERROR: cannot read benchmark file: {}".format(exc), file=sys.stderr)
        return 2

    if not baseline:
        print("ERROR: no benchmark lines parsed from baseline file: {}".format(
            args.baseline), file=sys.stderr)
        return 2
    if not current:
        print("ERROR: no benchmark lines parsed from current file: {}".format(
            args.current), file=sys.stderr)
        return 2

    rows, overallVerdict = CompareBenchmarks(baseline, current)
    PrintReport(rows)
    print()
    print("OVERALL: {}".format(overallVerdict))

    return 1 if overallVerdict == VERDICT_FAIL else 0


if __name__ == "__main__":
    sys.exit(Main())
