"""
experiment.py
Batch Size Experiment Orchestrator

Runs a pipeline+query across multiple batch sizes using the Strategy Pattern,
records the runtime for each, prints a comparison table, and identifies
the optimal batch size.

Usage (from main.py):
    from experiment import run_experiment
    run_experiment("mongodb", ["q1"], [1000, 5000, 10000, 25000, 50000])
"""

import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from utils.run_id_generator import generate_run_id
from db.loader              import init_schema, load_experiment, fetch_experiment_results
from tabulate               import tabulate
from pipelines              import STRATEGY_MAP, PipelineContext


def run_experiment(
    pipeline: str,
    queries: list,
    batch_sizes: list,
    show_report: bool = True,
) -> str:
    """
    Run a batch-size sweep experiment using the Strategy Pattern.

    Parameters
    ----------
    pipeline    : str  — one of 'mapreduce', 'pig', 'mongodb', 'hive'
    queries     : list — subset of ['q1', 'q2', 'q3']
    batch_sizes : list — list of batch sizes to test, e.g. [1000, 5000, 10000]
    show_report : bool — print the comparison table at the end

    Returns
    -------
    str — the experiment_id
    """
    experiment_id = f"exp_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{pipeline}"
    query_label   = "+".join(q.upper() for q in queries)

    print()
    print("=" * 70)
    print("  Batch Size Experiment")
    print("=" * 70)
    print(f"  Experiment ID : {experiment_id}")
    print(f"  Pipeline      : {pipeline.upper()}")
    print(f"  Queries       : {query_label}")
    print(f"  Batch Sizes   : {batch_sizes}")
    print(f"  Total Runs    : {len(batch_sizes)}")
    print("=" * 70)
    print()

    # ── Create the strategy via the Strategy Pattern ──────────────────────
    strategy_class = STRATEGY_MAP.get(pipeline)
    if strategy_class is None:
        raise ValueError(f"Unknown pipeline: {pipeline!r}")

    strategy = strategy_class()
    context  = PipelineContext(strategy)
    results  = []

    for i, bs in enumerate(batch_sizes, 1):
        run_id = generate_run_id(pipeline)
        print(f"\n{'─' * 70}")
        print(f"  Run {i}/{len(batch_sizes)} — Batch Size: {bs:,}")
        print(f"  Run ID: {run_id}")
        print(f"{'─' * 70}")

        try:
            context.run(run_id, bs, queries=queries)

            # Fetch the runtime from MySQL
            from db.loader import get_connection
            conn = get_connection()
            cur  = conn.cursor(dictionary=True)
            cur.execute(
                "SELECT runtime_seconds, total_records, num_batches "
                "FROM run_metadata WHERE run_id = %s", (run_id,)
            )
            meta = cur.fetchone()
            cur.close()
            conn.close()

            if meta:
                runtime   = meta["runtime_seconds"]
                total_rec = meta["total_records"]
                n_batches = meta["num_batches"]

                results.append({
                    "batch_size":      bs,
                    "run_id":          run_id,
                    "runtime_seconds": runtime,
                    "total_records":   total_rec,
                    "num_batches":     n_batches,
                    "status":          "OK",
                })

                # Save to batch_experiments table
                load_experiment(
                    experiment_id   = experiment_id,
                    pipeline        = pipeline,
                    query           = query_label,
                    batch_size      = bs,
                    run_id          = run_id,
                    runtime_seconds = runtime,
                    total_records   = total_rec,
                    num_batches     = n_batches,
                    created_at      = datetime.now(),
                )

                print(f"\n  ✓ Batch size {bs:,} completed in {runtime:.3f}s")
            else:
                results.append({
                    "batch_size": bs, "run_id": run_id,
                    "runtime_seconds": 0, "total_records": 0,
                    "num_batches": 0, "status": "NO_META",
                })

        except Exception as exc:
            print(f"\n  ✗ Batch size {bs:,} FAILED: {exc}")
            results.append({
                "batch_size": bs, "run_id": run_id,
                "runtime_seconds": 0, "total_records": 0,
                "num_batches": 0, "status": f"FAILED: {exc}",
            })

    # ── Print comparison report ────────────────────────────────────────────────
    if show_report and results:
        _print_experiment_report(experiment_id, pipeline, query_label, results)

    return experiment_id


def _print_experiment_report(experiment_id, pipeline, query_label, results):
    """Print the experiment comparison table with optimal batch size highlighted."""
    print()
    print("=" * 70)
    print("  Batch Size Experiment — Results")
    print("=" * 70)
    print(f"  Experiment ID : {experiment_id}")
    print(f"  Pipeline      : {pipeline.upper()}")
    print(f"  Queries       : {query_label}")
    print()

    headers = ["Batch Size", "Num Batches", "Total Records",
               "Runtime (s)", "Status", ""]
    table = []

    ok_results = [r for r in results if r["status"] == "OK"]
    optimal_bs = None
    if ok_results:
        optimal_bs = min(ok_results, key=lambda r: r["runtime_seconds"])["batch_size"]

    for r in results:
        marker = " ★ OPTIMAL" if r["batch_size"] == optimal_bs else ""
        table.append((
            f"{r['batch_size']:,}",
            f"{r['num_batches']:,}" if r["status"] == "OK" else "—",
            f"{r['total_records']:,}" if r["status"] == "OK" else "—",
            f"{r['runtime_seconds']:.3f}" if r["status"] == "OK" else "—",
            r["status"],
            marker,
        ))

    print(tabulate(table, headers=headers, tablefmt="rounded_outline",
                   colalign=("right", "right", "right", "right", "left", "left")))

    if optimal_bs is not None:
        opt = [r for r in ok_results if r["batch_size"] == optimal_bs][0]
        print()
        print(f"  ★ Optimal Batch Size: {optimal_bs:,}")
        print(f"    Runtime: {opt['runtime_seconds']:.3f} seconds")
        print(f"    Batches: {opt['num_batches']:,}")

        if len(ok_results) > 1:
            worst = max(ok_results, key=lambda r: r["runtime_seconds"])
            if worst["runtime_seconds"] > 0:
                speedup = worst["runtime_seconds"] / opt["runtime_seconds"]
                print(f"    Speedup vs worst ({worst['batch_size']:,}): "
                      f"{speedup:.2f}x faster")

    # ASCII bar chart
    if ok_results:
        print()
        print("  Runtime comparison (lower is better):")
        print()
        max_rt = max(r["runtime_seconds"] for r in ok_results)
        bar_width = 40
        for r in sorted(ok_results, key=lambda x: x["batch_size"]):
            bar_len = int((r["runtime_seconds"] / max_rt) * bar_width) if max_rt > 0 else 0
            bar = "█" * bar_len
            opt_mark = " ★" if r["batch_size"] == optimal_bs else ""
            print(f"  {r['batch_size']:>8,} │ {bar} {r['runtime_seconds']:.3f}s{opt_mark}")
        print()

    print("=" * 70)
    print()


def show_past_experiment(experiment_id: str) -> None:
    """Display results from a previously run experiment."""
    rows = fetch_experiment_results(experiment_id)
    if not rows:
        print(f"No experiment found with ID: {experiment_id}")
        return

    pipeline    = rows[0]["pipeline"]
    query_label = rows[0]["query"]

    results = []
    for r in rows:
        results.append({
            "batch_size":      r["batch_size"],
            "run_id":          r["run_id"],
            "runtime_seconds": r["runtime_seconds"],
            "total_records":   r["total_records"],
            "num_batches":     r["num_batches"],
            "status":          "OK",
        })

    _print_experiment_report(experiment_id, pipeline, query_label, results)
