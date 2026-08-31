"""CLI orchestrator: ingest -> transform -> report.

    python -m lakehouse.pipeline [--skip-ingest] [--only-report] [--step STEP] [--dry-run]

Same shape as the sibling Porto/terrapath-migration projects: a steps list,
critical-step-abort, an audit log row per step, --dry-run with zero data
side effects.
"""
import argparse
import sys
import traceback
import uuid
from datetime import datetime

import pandas as pd

from lakehouse import config, db, transform, report

STEPS = ["ingest", "transform", "report"]
CRITICAL_STEPS = {"ingest"}


def _log_run(con, run_id, step, status, start, error_message=None):
    con.execute(
        """INSERT INTO audit.pipeline_runs (run_id, step, start_time, end_time, status, error_message)
           VALUES (?, ?, ?, ?, ?, ?)""",
        [run_id, step, start, datetime.now(), status, error_message],
    )


def determine_steps(skip_ingest=False, only_report=False, only_step=None):
    if only_step:
        return [only_step]
    if only_report:
        return ["report"]
    steps = list(STEPS)
    if skip_ingest:
        steps.remove("ingest")
    return steps


def _ingest_step(con):
    from lakehouse import ingest

    paths = sorted((config.BASE_DIR / "data").glob("_events_wave*.csv"))
    if not paths:
        raise FileNotFoundError("no data/_events_wave*.csv found -- run `python -m data_gen.bootstrap` first")
    for path in paths:
        df = pd.read_csv(path, parse_dates=["event_ts", "ingested_at"])
        result = ingest.run(df, con)
        print(f"    [INGEST] {path.name} -> {result}")


def run(skip_ingest=False, only_report=False, only_step=None, dry_run=False):
    run_id = str(uuid.uuid4())
    steps = determine_steps(skip_ingest, only_report, only_step)
    con = db.get_connection()
    failed = False

    print(f"=== PIPELINE RUN {run_id} | steps={steps} ===")
    try:
        for step in steps:
            start = datetime.now()
            print(f"\n--- STEP: {step} ---")
            if dry_run:
                print(f"    [DRY-RUN] would run {step}")
                _log_run(con, run_id, step, "DRY_RUN", start)
                continue
            try:
                if step == "ingest":
                    _ingest_step(con)
                elif step == "transform":
                    transform.run(con=con)
                elif step == "report":
                    report.run(con=con)
                _log_run(con, run_id, step, "SUCCESS", start)
            except Exception as e:
                traceback.print_exc()
                _log_run(con, run_id, step, "FAILED", start, error_message=str(e))
                failed = True
                if step in CRITICAL_STEPS:
                    print(f"[ABORT] {step} failed and is critical -- stopping")
                    break
    finally:
        con.close()

    print(f"\n=== {'DONE' if not failed else 'FAILED'} ({run_id}) ===")
    return not failed


def main():
    parser = argparse.ArgumentParser(description="Run the CartMart lakehouse pipeline")
    parser.add_argument("--skip-ingest", action="store_true")
    parser.add_argument("--only-report", action="store_true")
    parser.add_argument("--step", choices=STEPS, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    ok = run(
        skip_ingest=args.skip_ingest, only_report=args.only_report,
        only_step=args.step, dry_run=args.dry_run,
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
