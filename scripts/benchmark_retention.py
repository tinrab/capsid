#!/usr/bin/env python3
"""Compare the retention membership query on a private copy of a node database."""

import argparse
import json
import sqlite3
import time
from pathlib import Path

from guest_images import digest

QUERY = "SELECT EXISTS(SELECT 1 FROM attempt_history WHERE id=?1) OR EXISTS(SELECT 1 FROM instances WHERE json_extract(record,'$.attempt')=?1)"
INDEX = "CREATE INDEX instances_current_attempt ON instances(json_extract(record,'$.attempt'))"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    database = args.report_dir / "database.db"
    with (
        sqlite3.connect(
            args.database.resolve().as_uri() + "?mode=ro", uri=True
        ) as source,
        sqlite3.connect(database) as target,
    ):
        source.backup(target)
    with sqlite3.connect(database) as connection:
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("DROP INDEX IF EXISTS instances_current_attempt")
        ids = [
            row[0]
            for row in connection.execute(
                "SELECT json_extract(record,'$.attempt') FROM instances"
            )
        ]
        if not ids:
            raise ValueError("benchmark requires instance records")

        def trials():
            results = []
            for _ in range(3):
                started = time.perf_counter()
                answers = [
                    connection.execute(QUERY, (identity,)).fetchone()[0]
                    for identity in ids
                ]
                results.append((time.perf_counter() - started, answers))
            return results

        before = trials()
        before_plan = list(connection.execute("EXPLAIN QUERY PLAN " + QUERY, (ids[0],)))
        connection.execute(INDEX)
        after = trials()
        after_plan = list(connection.execute("EXPLAIN QUERY PLAN " + QUERY, (ids[0],)))
        assert all(answers == before[0][1] for _, answers in before + after)
        report = {
            "result": "pass",
            "instances": len(ids),
            "lookups_per_trial": len(ids),
            "before_seconds": [seconds for seconds, _ in before],
            "after_seconds": [seconds for seconds, _ in after],
            "before_plan": before_plan,
            "after_plan": after_plan,
            "answers_identical": True,
            "query": QUERY,
            "index": INDEX,
            "driver_sha256": digest(Path(__file__)),
        }
    report["database_sha256"] = digest(database)
    (args.report_dir / "driver.py").write_bytes(Path(__file__).read_bytes())
    (args.report_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
