#!/usr/bin/env python3
"""
main.py — NASA Log ETL & Analytics Tool — Entry Point

Enhanced interactive CLI with Strategy Design Pattern:
  - Pipeline selection via PipelineContext + concrete strategies
  - Query selection (Q1, Q2, Q3, or any combination)
  - Single run mode
  - Batch size experiment mode (find optimal batch size)

Usage (interactive):
    python main.py

Usage (non-interactive):
    python main.py --pipeline mongodb --queries q1 --batch-size 10000
    python main.py --pipeline mongodb --queries q1,q2 --batch-size 10000 --report
    python main.py --pipeline mongodb --queries q1 --experiment 1000,5000,10000,25000,50000

Reporting utilities:
    python main.py --report                         # show most recent run
    python main.py --report --run-id <run_id>       # show specific run
    python main.py --list-runs                      # list all runs
    python main.py --compare <run_id_1> <run_id_2>  # compare two runs
    python main.py --list-experiments               # list all experiments
    python main.py --show-experiment <exp_id>        # show experiment results
"""

import sys
import os
import argparse

# ── Ensure project root is on the path ────────────────────────────────────────
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import config
from utils.run_id_generator import generate_run_id
from db.loader              import init_schema
from reporting.report       import show_report, list_runs, compare_runs
from pipelines              import STRATEGY_MAP, PipelineContext

# ── Pipeline labels for interactive menu ──────────────────────────────────────
PIPELINE_LABELS = {
    "1": "mapreduce",
    "2": "pig",
    "3": "mongodb",
    "4": "hive",
}

QUERY_LABELS = {
    "1": ["q1"],
    "2": ["q2"],
    "3": ["q3"],
    "4": ["q1", "q2", "q3"],
}

DEFAULT_EXPERIMENT_SIZES = [1000, 5000, 10000, 25000, 50000, 100000]


# ── Interactive menu ──────────────────────────────────────────────────────────

def _interactive_menu() -> tuple:
    """
    Display the full interactive menu and return
    (pipeline_name, queries, batch_size, mode, experiment_sizes).
    mode is 'single' or 'experiment'.
    """
    print()
    print("=" * 55)
    print("    NASA Log ETL & Analytics Tool")
    print("=" * 55)

    # ── Pipeline selection ────────────────────────────────────────────────
    print()
    print("  Select execution pipeline:")
    print("    1. MapReduce  (Hadoop Streaming)")
    print("    2. Apache Pig")
    print("    3. MongoDB")
    print("    4. Apache Hive")
    print()

    while True:
        choice = input("  Enter choice (1-4): ").strip()
        if choice in PIPELINE_LABELS:
            pipeline = PIPELINE_LABELS[choice]
            break
        print("    ✗ Invalid choice. Please enter 1, 2, 3, or 4.")

    # ── Query selection ───────────────────────────────────────────────────
    print()
    print("  Select queries to run:")
    print("    1. Q1 — Daily Traffic Summary")
    print("    2. Q2 — Top 20 Requested Resources")
    print("    3. Q3 — Hourly Error Analysis")
    print("    4. All (Q1 + Q2 + Q3)")
    print()

    while True:
        choice = input("  Enter choice (1-4): ").strip()
        if choice in QUERY_LABELS:
            queries = QUERY_LABELS[choice]
            break
        print("    ✗ Invalid choice. Please enter 1, 2, 3, or 4.")

    # ── Mode selection ────────────────────────────────────────────────────
    print()
    print("  Select mode:")
    print("    1. Single Run (one batch size)")
    print("    2. Batch Size Experiment (find optimal)")
    print()

    while True:
        choice = input("  Enter choice (1-2): ").strip()
        if choice in ("1", "2"):
            break
        print("    ✗ Invalid choice. Please enter 1 or 2.")

    if choice == "1":
        # Single run — ask for batch size
        while True:
            raw = input(f"  Enter batch size [default {config.BATCH_SIZE}]: ").strip()
            if raw == "":
                batch_size = config.BATCH_SIZE
                break
            try:
                batch_size = int(raw)
                if batch_size < 1:
                    raise ValueError
                break
            except ValueError:
                print("    ✗ Batch size must be a positive integer.")

        return pipeline, queries, batch_size, "single", None

    else:
        # Experiment mode — ask for batch sizes
        default_str = ",".join(str(s) for s in DEFAULT_EXPERIMENT_SIZES)
        print(f"  Enter batch sizes (comma-separated)")
        raw = input(f"  [default {default_str}]: ").strip()

        if raw == "":
            sizes = DEFAULT_EXPERIMENT_SIZES
        else:
            try:
                sizes = [int(s.strip()) for s in raw.split(",")]
                if any(s < 1 for s in sizes):
                    raise ValueError
            except ValueError:
                print("    ✗ Invalid input. Using defaults.")
                sizes = DEFAULT_EXPERIMENT_SIZES

        sizes = sorted(set(sizes))
        return pipeline, queries, 0, "experiment", sizes


# ── Pipeline executor (using Strategy Pattern) ────────────────────────────────

def _execute_pipeline(pipeline: str, batch_size: int, queries: list) -> str:
    """
    Generate a run_id, initialise the schema, create the appropriate
    strategy, and execute via PipelineContext.  Returns the run_id.
    """
    run_id = generate_run_id(pipeline)
    query_label = ", ".join(q.upper() for q in queries)
    print(f"\n[main] Run ID     : {run_id}")
    print(f"[main] Pipeline   : {pipeline.upper()}")
    print(f"[main] Queries    : {query_label}")
    print(f"[main] Batch Size : {batch_size:,}")

    # Init schema — NOT included in runtime measurement
    print("[main] Initialising MySQL schema...")
    try:
        init_schema()
    except RuntimeError as exc:
        print(f"\n[ERROR] MySQL schema initialisation failed:\n{exc}")
        sys.exit(1)

    # ── Strategy Pattern: create strategy and context ─────────────────────
    strategy_class = STRATEGY_MAP.get(pipeline)
    if strategy_class is None:
        print(f"\n[ERROR] Unknown pipeline: {pipeline!r}")
        sys.exit(1)

    strategy = strategy_class()
    context  = PipelineContext(strategy)

    print(f"[main] Launching {pipeline.upper()} pipeline...\n")
    try:
        context.run(run_id, batch_size, queries)
    except FileNotFoundError as exc:
        print(f"\n[ERROR] File not found:\n{exc}")
        sys.exit(1)
    except RuntimeError as exc:
        print(f"\n[ERROR] Pipeline failed:\n{exc}")
        sys.exit(1)

    return run_id


# ── Experiment executor ───────────────────────────────────────────────────────

def _execute_experiment(pipeline: str, queries: list, batch_sizes: list) -> str:
    """Run the batch size experiment."""
    from experiment import run_experiment

    # Init schema first
    print("[main] Initialising MySQL schema...")
    try:
        init_schema()
    except RuntimeError as exc:
        print(f"\n[ERROR] MySQL schema initialisation failed:\n{exc}")
        sys.exit(1)

    return run_experiment(pipeline, queries, batch_sizes)


# ── Argument parser ───────────────────────────────────────────────────────────

def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="NASA Log ETL & Analytics Tool — Multi-Pipeline (Strategy Pattern)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py                                                  # interactive
  python main.py --pipeline mongodb --queries q1 --batch-size 10000
  python main.py --pipeline mongodb --queries q1,q2 --batch-size 50000 --report
  python main.py --pipeline mongodb --queries q1 --experiment 1000,5000,10000,25000,50000
  python main.py --report --run-id run_20250426_143200_mapreduce
  python main.py --list-runs
  python main.py --list-experiments
  python main.py --show-experiment exp_20250512_103000_mongodb
  python main.py --compare run_id_1 run_id_2
        """,
    )
    parser.add_argument(
        "--pipeline", "-p",
        choices=list(STRATEGY_MAP.keys()),
        metavar="PIPELINE",
        help="Execution pipeline: mapreduce | pig | mongodb | hive"
    )
    parser.add_argument(
        "--queries", "-q",
        type=str, default=None, metavar="QUERIES",
        help="Queries to run: q1,q2,q3 or any subset (default: q1,q2,q3)"
    )
    parser.add_argument(
        "--batch-size", "-b",
        type=int, default=None, metavar="N",
        help=f"Number of log records per batch (default: {config.BATCH_SIZE})"
    )
    parser.add_argument(
        "--experiment", "-e",
        type=str, default=None, metavar="SIZES",
        help="Run batch size experiment with comma-separated sizes, "
             "e.g. 1000,5000,10000,25000,50000"
    )
    parser.add_argument(
        "--report", "-r",
        action="store_true",
        help="Display report after pipeline completes (or standalone)"
    )
    parser.add_argument(
        "--run-id", type=str, default=None, metavar="RUN_ID",
        help="Show report for this specific run ID"
    )
    parser.add_argument(
        "--list-runs", action="store_true",
        help="List all past runs with metadata"
    )
    parser.add_argument(
        "--compare", nargs="+", metavar="RUN_ID",
        help="Compare runtime metadata of two or more runs"
    )
    parser.add_argument(
        "--list-experiments", action="store_true",
        help="List all past batch size experiments"
    )
    parser.add_argument(
        "--show-experiment", type=str, default=None, metavar="EXP_ID",
        help="Show results from a past experiment"
    )
    return parser


def _parse_queries(raw: str) -> list:
    """Parse a comma-separated query string into a list."""
    valid = {"q1", "q2", "q3"}
    queries = [q.strip().lower() for q in raw.split(",")]
    for q in queries:
        if q not in valid:
            print(f"Error: unknown query '{q}'. Valid: q1, q2, q3")
            sys.exit(1)
    return queries


# ── List experiments ──────────────────────────────────────────────────────────

def _list_experiments():
    """Display all past experiments."""
    from db.loader import fetch_experiments
    from tabulate import tabulate

    exps = fetch_experiments()
    if not exps:
        print("No experiments found in the database.")
        return

    headers = ["experiment_id", "pipeline", "queries", "# sizes", "started_at"]
    table = [
        (e["experiment_id"], e["pipeline"], e["query"],
         e["num_sizes"], e["started_at"])
        for e in exps
    ]
    print()
    print("=" * 70)
    print("  All Batch Size Experiments")
    print("=" * 70)
    print(tabulate(table, headers=headers, tablefmt="rounded_outline"))
    print()


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = _build_arg_parser()
    args   = parser.parse_args()

    # ── Reporting-only modes ──────────────────────────────────────────────────
    if args.list_runs:
        list_runs()
        return

    if args.compare:
        compare_runs(args.compare)
        return

    if args.list_experiments:
        _list_experiments()
        return

    if args.show_experiment:
        from experiment import show_past_experiment
        show_past_experiment(args.show_experiment)
        return

    if args.report and args.pipeline is None:
        show_report(run_id=args.run_id)
        return

    # ── Pipeline execution ────────────────────────────────────────────────────
    if args.pipeline:
        # Non-interactive mode
        pipeline = args.pipeline
        queries  = _parse_queries(args.queries) if args.queries else ["q1", "q2", "q3"]

        if args.experiment:
            # Experiment mode via CLI
            try:
                sizes = sorted(set(int(s.strip()) for s in args.experiment.split(",")))
            except ValueError:
                print("Error: --experiment must be comma-separated integers.")
                sys.exit(1)
            _execute_experiment(pipeline, queries, sizes)
            return

        # Single run mode
        batch_size = args.batch_size if args.batch_size else config.BATCH_SIZE
        if batch_size < 1:
            print("Error: --batch-size must be a positive integer.")
            sys.exit(1)
        run_id = _execute_pipeline(pipeline, batch_size, queries)

        # Post-run report
        if args.report:
            show_report(run_id=run_id)

    else:
        # Interactive menu
        pipeline, queries, batch_size, mode, exp_sizes = _interactive_menu()

        if mode == "experiment":
            _execute_experiment(pipeline, queries, exp_sizes)
        else:
            run_id = _execute_pipeline(pipeline, batch_size, queries)

            # Ask if user wants to see the report
            ans = input("\nDisplay report for this run? (y/n): ").strip().lower()
            if ans in ("y", "yes"):
                show_report(run_id=run_id)


if __name__ == "__main__":
    main()
