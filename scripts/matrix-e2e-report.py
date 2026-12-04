#!/usr/bin/env python3
"""
The summary report of the end-to-end matrix.

The matrix crosses the three axes of the product (the message queue, the HA mode and the landing
of the sink) with each other: every combination is a cell of the matrix, and every cell is
verified the same way (the rows of the source land in the destination, and the HA mode hands the
stream over to the other replica when the leader dies).

This script reads the result of every cell and renders the matrix as markdown: one table per
landing, the message queue on the rows and the HA mode on the columns.

Usage:
    matrix-e2e-report.py --cells /tmp/cdc-matrix-e2e/cells --out /tmp/cdc-matrix-e2e/report.md

The exit code is 0 when every cell passed and 1 when one of them did not.
"""

import argparse
import glob
import os
import sys
from collections import OrderedDict

# The axes of the matrix, in the order they are rendered in.
QUEUES = ("redis", "kafka", "rocketmq")
MODES = ("none", "jdbc", "zookeeper", "redis")
LANDINGS = ("log", "jdbc", "postgresql", "es")


def read_cells(directory):
    """Reads the result of the cells of the run.

    Every cell writes a file whose fields are tab separated: the name of the cell, the queue, the
    HA mode, the landing, the variant of the cell, the status, the duration in seconds,
    the detail of a failure and the fault the cell was put under (empty when it had none).

    The variant of a cell is the list of its variants: "pos" (the file and the position in the
    binlog), "gtid" (the set of the transactions the server has executed) and "nokey" (the
    capture builds no key).

    :param directory: the directory of the results
    :return: the cells, the name of the cell -> the result
    """
    cells = OrderedDict()
    for path in sorted(glob.glob(os.path.join(directory, "*.tsv"))):
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.rstrip("\n")
                if not line:
                    continue
                parts = line.split("\t")
                if len(parts) < 5:
                    continue
                name = parts[0]
                if len(parts) >= 8:
                    # the variant of the cell is in the file
                    variant = parts[4]
                    status = parts[5]
                    seconds = parts[6]
                    detail = parts[7]
                else:
                    # a run of an older version: the capture read the binlog in the file/pos mode
                    variant = "pos"
                    status = parts[4]
                    seconds = parts[5] if len(parts) > 5 else ""
                    detail = parts[6] if len(parts) > 6 else ""
                fault = parts[8] if len(parts) >= 9 else ""
                cells[name] = {
                    "name": name,
                    "queue": parts[1],
                    "mode": parts[2],
                    "landing": parts[3],
                    "variant": variant,
                    "status": status,
                    "seconds": seconds,
                    "detail": detail,
                    "fault": fault,
                }
    return cells


def table(rows):
    """Renders a markdown table.

    :param rows: the rows, the first one is the header
    :return: the markdown
    """
    if not rows:
        return ""
    out = ["| " + " | ".join(str(c) for c in rows[0]) + " |"]
    out.append("| " + " | ".join("---" for _ in rows[0]) + " |")
    for row in rows[1:]:
        out.append("| " + " | ".join(str(c) for c in row) + " |")
    return "\n".join(out)


def section(title, rows):
    """Renders a section of the report: a heading and a table.

    :param title: the title of the section
    :param rows: the rows of the table, the first one is the header
    :return: the markdown
    """
    return "### %s\n\n%s\n" % (title, table(rows))


def mark(cell):
    """The mark of a cell of the matrix: the tick of the passed cells, the cross of the others.

    :param cell: the result of the cell
    :return: the mark
    """
    if cell is None:
        return "-"
    if cell["status"] == "ok":
        return "✅"
    return "❌"


def build_report(cells, source=""):
    """Renders the whole report.

    :param cells: the results of the cells
    :param source: the version of the source of the run (the version of MySQL)
    :return: the markdown and the list of the problems
    """
    passed = [c for c in cells.values() if c["status"] == "ok"]
    failed = [c for c in cells.values() if c["status"] != "ok"]
    problems = []
    for cell in failed:
        problems.append("%s: %s" % (cell["name"], cell["detail"] or "the cell failed"))

    out = []
    out.append("## The end-to-end matrix\n")
    out.append("**Verdict: %s**\n" % ("PASS" if not problems else "FAIL"))

    for landing in LANDINGS:
        rows = [["the queue"] + list(MODES)]
        for queue in QUEUES:
            row = [queue]
            for mode in MODES:
                cell = None
                for candidate in cells.values():
                    if candidate["variant"] != "pos":
                        # the cells of a variant have a table of their own
                        continue
                    if candidate["queue"] == queue and candidate["mode"] == mode \
                            and candidate["landing"] == landing:
                        cell = candidate
                        break
                if cell is None:
                    row.append("-")
                    continue
                mark_text = mark(cell)
                if cell["seconds"]:
                    mark_text += " %ss" % cell["seconds"]
                row.append(mark_text)
            rows.append(row)
        out.append(section("The landing of the %s" % landing, rows))

    # The cells of the GTID mode: the capture reads the binlog in the GTID mode (the position is
    # the set of the transactions that the server has executed).
    gtid_cells = [c for c in cells.values() if "gtid" in c["variant"].split(",")]
    if gtid_cells:
        rows = [["the cell", "the queue", "the HA mode", "the landing", "the result", "the seconds"]]
        for cell in gtid_cells:
            rows.append([
                cell["name"],
                cell["queue"],
                cell["mode"],
                cell["landing"],
                mark(cell),
                cell["seconds"],
            ])
        out.append(section("The cells of the GTID mode", rows))

    # The cells of the capture that builds no key: the rows have no identity of their own, and
    # the landing has to find the row that a change replaces in the image before the change.
    nokey_cells = [c for c in cells.values() if "nokey" in c["variant"].split(",")]
    if nokey_cells:
        rows = [["the cell", "the queue", "the HA mode", "the landing", "the result", "the seconds"]]
        for cell in nokey_cells:
            rows.append([
                cell["name"],
                cell["queue"],
                cell["mode"],
                cell["landing"],
                mark(cell),
                cell["seconds"],
            ])
        out.append(section("The cells of the capture that builds no key", rows))

    # The cells that were put under a fault: the source (and the queue) of the cell stopped
    # answering for a while, and the capture had to reconnect and to resume from its offset.
    faulted_cells = [c for c in cells.values() if c.get("fault")]
    if faulted_cells:
        rows = [["the cell", "the queue", "the HA mode", "the landing", "the fault", "the result",
                 "the seconds"]]
        for cell in faulted_cells:
            rows.append([
                cell["name"],
                cell["queue"],
                cell["mode"],
                cell["landing"],
                cell["fault"],
                mark(cell),
                cell["seconds"],
            ])
        out.append(section("The cells under a fault", rows))

    duration = 0
    for cell in cells.values():
        try:
            duration += int(cell["seconds"])
        except (TypeError, ValueError):
            pass

    out.append(
        section(
            "The summary",
            [
                ["Item", "Value"],
                ["the version of MySQL", source or "-"],
                ["the cells", len(cells)],
                ["the passed cells", len(passed)],
                ["the failed cells", len(failed)],
                ["the cells under a fault", len(faulted_cells)],
                ["the time of the cells", "%ss" % duration],
            ],
        )
    )

    if problems:
        out.append("### The problems\n")
        for problem in problems:
            out.append("- %s" % problem)
        out.append("")

    return "\n".join(out), problems


def main():
    parser = argparse.ArgumentParser(description="the summary report of the end-to-end matrix")
    parser.add_argument("--cells", required=True, help="the directory of the results of the cells")
    parser.add_argument("--out", default="", help="the report file")
    parser.add_argument("--summary", default="", help="the GitHub job summary file")
    parser.add_argument("--source", default="", help="the version of the source of the run")
    args = parser.parse_args()

    cells = read_cells(args.cells)
    report, problems = build_report(cells, args.source)

    print(report)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(report + "\n")
    if args.summary:
        with open(args.summary, "a", encoding="utf-8") as f:
            f.write(report + "\n")

    if problems:
        print("\nthe matrix failed: %s" % "; ".join(problems), file=sys.stderr)
        return 1
    if not cells:
        print("\nthere was no cell to report", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
