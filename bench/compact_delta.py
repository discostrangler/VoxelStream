"""Benchmark Delta OPTIMIZE on a temporary copy of a completed events table."""

import argparse
import json
import shutil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable


def table_stats(table):
    files = table.get_add_actions()
    return {"version": table.version(), "active_files": files.num_rows,
            "active_bytes": sum(files.column("size_bytes").to_pylist())}


def event_counts(table):
    events = table.to_pyarrow_table(columns=["type", "ts"])
    minute = pc.cast(pc.floor(pc.divide(events["ts"], 60.0)), pa.int64())
    by_minute = events.append_column("minute", minute).group_by(["type", "minute"])
    return {(row["type"], row["minute"]): row["count_all"]
            for row in by_minute.aggregate([([], "count_all")]).to_pylist()}


def compare_queries(before, after, repeats):
    expected = event_counts(before)  # Warm both snapshots before timing.
    if event_counts(after) != expected:
        raise RuntimeError("Compaction changed the event counts by type and minute")

    tables = (before, after)
    timings = ([], [])
    for round_idx in range(repeats):
        order = (0, 1) if round_idx % 2 == 0 else (1, 0)
        for i in order:
            start = perf_counter()
            actual = event_counts(tables[i])
            timings[i].append((perf_counter() - start) * 1_000)
            if actual != expected:
                raise RuntimeError("A timed query returned different event counts")
    return sum(expected.values()), timings


def benchmark(source, out, repeats):
    source, out = source.resolve(), out.resolve()
    if out == source or source in out.parents:
        raise ValueError("Write the summary outside the source table")
    if not (source / "_delta_log").is_dir():
        raise ValueError(f"Expected a local Delta table at {source}")
    if repeats < 1:
        raise ValueError("The number of query repeats must be positive")

    source_version = DeltaTable(str(source)).version()
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="delta-compaction-", dir=out.parent) as work:
        copy = Path(work) / "events"
        shutil.copytree(source, copy)
        copied_table = DeltaTable(str(copy))
        if copied_table.version() != source_version or DeltaTable(str(source)).version() != source_version:
            raise RuntimeError("Source table changed during copying. Run after the pipeline stops.")

        before = DeltaTable(str(copy), version=source_version)
        before_stats = table_stats(before)
        if not before_stats["active_files"]:
            raise ValueError("The events table contains no active data files")
        start = perf_counter()
        metrics = copied_table.optimize.compact()
        compaction_ms = (perf_counter() - start) * 1_000
        after = DeltaTable(str(copy))
        after_stats = table_stats(after)
        rows, (before_ms, after_ms) = compare_queries(before, after, repeats)

        for stats, times in ((before_stats, before_ms), (after_stats, after_ms)):
            stats["query_ms"] = [round(ms, 3) for ms in times]
            stats["query_median_ms"] = round(median(times), 3)
        summary = {
            "source": str(source),
            "query": "count events by type and Unix minute (Delta-rs / PyArrow)",
            "rows": rows,
            "identical_query_results": True,
            "before": before_stats,
            "after": after_stats,
            "active_files_removed": before_stats["active_files"] - after_stats["active_files"],
            "query_speedup": round(median(before_ms) / median(after_ms), 3),
            "compaction_ms": round(compaction_ms, 3),
            "optimize_metrics": metrics,
        }
        report = Path(work) / "summary.json"
        report.write_text(json.dumps(summary, indent=2) + "\n")
        report.replace(out)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", type=Path, required=True, help="path to the completed Delta events table")
    parser.add_argument("--out", type=Path, required=True, help="output JSON file outside the source table")
    parser.add_argument("--repeats", type=int, default=10, help="timed queries per snapshot after warm-up")
    args = parser.parse_args()
    try:
        summary = benchmark(args.table, args.out, args.repeats)
    except (ValueError, RuntimeError) as exc:
        parser.exit(1, f"{exc}\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
