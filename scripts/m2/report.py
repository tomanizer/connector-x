"""Recompute the compact review table from the retained synthetic measurements."""
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
import sys

from compare import SMALL, WIDTH, matrix, summary

FAILURE_TYPES = {
    "fork": "RuntimeError", "native": "RuntimeError", "upstream": "RuntimeError",
    "prepare": "RuntimeError", "pyodbc": "ProgrammingError", "psycopg": "UndefinedTable",
    "arrow_odbc": "Error", "polars_odbc": "Error",
}


def group(trials):
    records = defaultdict(list)
    probes = {}
    expected = set(matrix())
    for r in trials:
        case = tuple(r[key] for key in ("route", "kind", "rows", "parts"))
        if any(type(r[k]) is not int for k in ("round", "parts", "rows")) or case not in expected:
            raise ValueError("unexpected workload")
        if r["probe"] == "read":
            if r["round"] != len(records[case]):
                raise ValueError("missing or duplicate round")
            records[case].append(r)
        else:
            key = (*case[:2], r["probe"])
            if (r["round"] != 0 or key in probes or case[2:] != (SMALL, 1)
                    or r["probe"] not in ("failure", "drop")
                    or (r["probe"] == "drop" and r["kind"] != "arrow_stream")):
                raise ValueError("unexpected control")
            probes[key] = r
    if records.keys() != expected:
        raise ValueError("missing qualification case")
    return records, probes


def render(root, output):
    trials = map(json.loads, (root / "raw.jsonl").read_text().splitlines())
    records, probes = group(trials)
    fields = ("rps", "mibps", "wall", "first", "verify", "rss", "cpu", "server_cpu", "recovery")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(["route", "output", "rows", "partitions", "status", "budget", "n", "sessions",
                     "calls", *[k+s for k in fields for s in ("", "_mad")]])
    for case in sorted(records):
        runs = records[case]
        warm = runs[1:]
        required = ["failure", "drop"] if case[1] == "arrow_stream" else ["failure"]
        controls = [probes.get((*case[:2], probe), {}).get("ok", False) for probe in required]
        if (not all(controls) or not all(r["ok"] for r in runs)
                or len(warm) not in (5, 10)):
            writer.writerow([*case, "blocked", False, len(warm), "", "", *([""]*2*len(fields))])
            continue
        stats = summary(warm)
        if stats["status"] == "noisy" and len(warm) < 10:
            raise ValueError("missing noise repeat")
        writer.writerow([*case, stats["status"], stats["budget"], len(warm), stats["sessions"],
                         "/".join(map(str, stats["calls"])),
                         *[round(x, 6) for k in fields for x in stats[k]]])


def validate(trials):
    """Only issue a comparison for a complete, internally consistent experiment."""
    trials = list(trials)
    records, probes = group(trials)
    required = {(route, kind, "failure") for route, kind, *_ in records}
    required.update((route, kind, "drop") for route, kind, _ in list(required)
                    if kind == "arrow_stream")
    if probes.keys() != required:
        raise ValueError("missing control")

    def numbers(record, *keys):
        for key in keys:
            v = record.get(key)
            if type(v) not in (int, float) or not math.isfinite(v) or v < 0:
                raise ValueError(f"invalid {key}")

    for r in trials:
        if r["ok"] is not True or "error" in r:
            raise ValueError("failed qualification or trial")
        counts = ("sessions", "calls", "samples", "hits", "reads")
        numbers(r, "recovery", "server_cpu", "db_ms", *counts)
        if any(type(r[k]) is not int for k in counts) or not r["samples"]:
            raise ValueError("missing observation")
        # trial() resets the counter and counts only SELECTs against bench.
        if bool(r["calls"]) != (r["probe"] != "failure"):
            raise ValueError("inconsistent database work")
        if r["probe"] == "failure":
            if r.get("exception") != FAILURE_TYPES[r["route"]]:
                raise ValueError("missing failure evidence")
        elif r["probe"] == "drop":
            numbers(r, "close")
        else:
            numbers(r, "rps", "mibps", "rss", "cpu", "wall", "first", "verify", "batches")
            if (not r["rss"] or type(r["batches"]) is not int or not 1 <= r["batches"] <= r["rows"]
                    or (r["batches"] > 1) != (r["kind"] == "arrow_stream")
                    or not 0 < r["first"] <= r["wall"]
                    or r["verify"] > r["wall"]
                    or not math.isclose(r["rps"], r["rows"] / r["wall"])
                    or not math.isclose(r["mibps"], r["rps"] * (8 + WIDTH[r["rows"]]) / 2**20)):
                raise ValueError("inconsistent measurement")
        if r["probe"] != "read" and (r["sessions"] > 8 or r["recovery"] + r.get("close", 0) >= 10):
            raise ValueError("failed recovery control")

    # study() repeats every match in a noisy group, including stable peers.
    repeat = {case[1:] for case, runs in records.items()
              if summary(runs[1:6])["status"] == "noisy"}
    for case, runs in records.items():
        if len(runs) != (11 if case[1:] in repeat else 6):
            raise ValueError("incomplete or extra measured rounds")
    return {case: summary(runs[1:]) for case, runs in records.items()}


def compare_routes(summaries, odbc_only=False):
    """Use the best eligible external route separately for each metric."""
    groups = defaultdict(dict)
    for (route, *shape), stats in summaries.items():
        if odbc_only and route not in ("fork", "prepare", "arrow_odbc", "pyodbc", "polars_odbc"):
            continue
        if stats["status"] == "ok" and stats["budget"]:
            groups[tuple(shape)][route] = stats
    for shape in sorted({case[1:] for case in matrix()}):
        group = groups[shape]
        fork = set(group).intersection({"native", "fork", "prepare"})
        external = set(group).difference(fork)
        if not fork or not external:
            raise ValueError(f"missing eligible comparator for {shape}")
        result = dict(zip(("output", "rows", "parts"), shape, strict=True))
        qualified = False
        for label, metric, direction in (("rate", "rps", 1), ("rss", "rss", -1)):
            def best(routes):
                return max(sorted(routes), key=lambda r: direction * group[r][metric][0])

            candidate, alternative = best(fork), best(external)
            value, mad = group[candidate][metric]
            reference, spread = group[alternative][metric]
            margin = direction * (value - reference) / reference
            noise = 2 * max(mad / value, spread / reference)
            qualified |= margin >= 0.20 and margin > noise
            result.update({label + "_fork": candidate, label + "_other": alternative,
                           label + "_margin": margin, label + "_noise": noise})
        yield dict(result, qualified=qualified)


def decision(root, output):
    trials = [json.loads(line) for line in (root / "raw.jsonl").read_text().splitlines()]
    summaries = validate(trials)
    rows = [dict(scope=scope, **r) for scope in ("all", "odbc")
            for r in compare_routes(summaries, odbc_only=scope == "odbc")]
    writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})


if __name__ == "__main__":
    if sys.argv[2:] == ["--decision"]:
        decision(Path(sys.argv[1]), sys.stdout)
    elif len(sys.argv) == 2:
        render(Path(sys.argv[1]), sys.stdout)
    else:
        raise SystemExit("usage: report.py <results-directory> [--decision]")
