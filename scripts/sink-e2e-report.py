#!/usr/bin/env python3
"""
The summary report of the end-to-end test of the landings of the sink.

It renders the results of the checks that scripts/sink-e2e.sh made (the file of the checks), the
state of the three processes (the capture and the two sinks) and the rows of the source and of the
two destinations, as a markdown summary.

Usage:
    sink-e2e-report.py --checks checks.tsv --source source.txt --mysql mysql.txt \
                       --postgresql postgresql.txt --workload workload.env \
                       --capture-status capture.json --sink-status sink.json \
                       --sink2-status sink2.json --pg-status pg.json \
                       --out report.md --summary summary.md

The exit code is 0 when every check passed and 1 when one of them failed.
"""

import argparse
import json
import os
import sys

# The tail of a log that goes into the report when the run failed.
LOG_TAIL = 25


def read_checks(path):
    """Reads the file of the checks.

    Every line is "status<TAB>name<TAB>detail"; the status is "ok" or "failed".

    :param path: the path of the file
    :return: the list of the checks
    """
    checks = []
    if not path or not os.path.exists(path):
        return checks
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line.strip():
                continue
            parts = line.split("\t")
            status = parts[0].strip()
            name = parts[1].strip() if len(parts) > 1 else ""
            detail = parts[2].strip() if len(parts) > 2 else ""
            checks.append((status, name, detail))
    return checks


def read_lines(path):
    """Reads a file of lines (the snapshot of the rows of a table).

    :param path: the path of the file
    :return: the list of the lines, without the empty ones
    """
    if not path or not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [line.rstrip("\n") for line in f if line.strip()]


def read_json(path):
    """Reads a JSON file.

    :param path: the path of the file
    :return: the object, an empty one when the file is not there or is broken
    """
    if not path or not os.path.exists(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def read_workload(path):
    """Reads the file of the workload (the "key=value" lines).

    :param path: the path of the file
    :return: the values, keyed by their name
    """
    values = {}
    if not path or not os.path.exists(path):
        return values
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or "=" not in line:
                continue
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip()
    return values


def escape(text):
    """Escapes the text of a cell of a table (a bar would open a new cell).

    :param text: the text
    :return: the escaped text
    """
    return str(text).replace("|", "\\|").replace("\n", " ").strip()


def table(rows):
    """Renders a markdown table.

    :param rows: the rows, the first one is the header
    :return: the markdown
    """
    if not rows:
        return ""
    out = ["| " + " | ".join(escape(c) for c in rows[0]) + " |"]
    out.append("| " + " | ".join("---" for _ in rows[0]) + " |")
    for row in rows[1:]:
        out.append("| " + " | ".join(escape(c) for c in row) + " |")
    return "\n".join(out)


def section(title, rows):
    """Renders a section of the report: a heading and a table.

    :param title: the title of the section
    :param rows: the rows of the table, the first one is the header
    :return: the markdown
    """
    return "### %s\n\n%s\n" % (title, table(rows))


def tail(path, lines=LOG_TAIL):
    """The tail of a log file.

    :param path: the path of the file
    :param lines: the number of the lines
    :return: the text of the tail, empty when the file is not there
    """
    if not path or not os.path.exists(path):
        return ""
    with open(path, encoding="utf-8", errors="replace") as f:
        content = f.read().splitlines()
    return "\n".join(content[-lines:])


def counters(status):
    """The counters of a process.

    :param status: the /status of the process
    :return: the counters
    """
    return status.get("counters", {}) if isinstance(status, dict) else {}


def build_report(args):
    """Renders the whole report.

    :param args: the arguments of the command line
    :return: the markdown of the report and the list of the problems
    """
    checks = read_checks(args.checks)
    workload = read_workload(args.workload)
    source = read_lines(args.source)
    mysql = read_lines(args.mysql)
    postgresql = read_lines(args.postgresql)
    capture = read_json(args.capture_status)
    sink = read_json(args.sink_status)
    sink2 = read_json(args.sink2_status)
    pg = read_json(args.pg_status)

    failed = [c for c in checks if c[0] != "ok"]
    problems = ["%s (%s)" % (c[1], c[2]) for c in failed if c[2]]
    problems += [c[1] for c in failed if not c[2]]
    if not checks:
        # the run died before the first check: it did not pass
        problems.append("the test did not run")
    verdict = "PASS" if checks and not failed else "FAIL"

    out = []
    out.append("## The end-to-end test of the landings\n")
    out.append("**Verdict: %s**\n" % verdict)

    out.append(
        section(
            "The workload",
            [
                ["Item", "Value"],
                ["the source table", "%s.%s" % (workload.get("db", "?"), workload.get("table", "?"))],
                [
                    "the table without a primary key",
                    "%s.%s" % (workload.get("db", "?"), workload.get("nopk_table", "?")),
                ],
                [
                    "the table of the text of the Asian languages",
                    "%s.%s" % (workload.get("db", "?"), workload.get("cjk_table", "?")),
                ],
                ["the destination of MySQL", "%s.%s" % (workload.get("dest", "?"), workload.get("table", "?"))],
                [
                    "the destination of PostgreSQL",
                    "%s.%s" % (workload.get("dest", "?"), workload.get("table", "?")),
                ],
                ["the rows of the test", workload.get("rows", "?")],
                ["the consumer group of MySQL", workload.get("group", "?")],
                ["the members of the group", workload.get("group_members", "?")],
                ["the rows of the group", workload.get("group_rows", "?")],
                ["the rows without a primary key", workload.get("nopk_rows", "?")],
                ["the rows of the text of the Asian languages", workload.get("cjk_rows", "?")],
                ["the messages expected", workload.get("expected", "?")],
                ["the messages handled", workload.get("handled", "?")],
                ["the messages that could not be decoded", workload.get("poisoned", "?")],
                ["the rows of the source", len(source)],
            ],
        )
    )

    rows = [["Check", "Result", "Detail"]]
    if not checks:
        rows.append(["no check ran", "-", "the test did not get to the first check"])
    for status, name, detail in checks:
        rows.append([name, "PASS" if status == "ok" else "FAIL", detail])
    out.append(section("The checks", rows))

    # the rows of the source and of the two destinations, side by side: a difference is visible
    count = max(len(source), len(mysql), len(postgresql))
    rows = [["#", "the source", "MySQL", "PostgreSQL"]]
    for i in range(count):
        left = source[i] if i < len(source) else ""
        middle = mysql[i] if i < len(mysql) else ""
        right = postgresql[i] if i < len(postgresql) else ""
        rows.append([i + 1, left, middle, right])
    out.append(section("The rows", rows))

    out.append(
        section(
            "The processes",
            [
                [
                    "Process",
                    "The queue",
                    "The group",
                    "The landing",
                    "Handled",
                    "Poisoned",
                    "Failures",
                    "The implementations",
                ],
                [
                    "the capture",
                    capture.get("mq", {}).get("type", "?"),
                    "-",
                    "-",
                    workload.get("published", "?"),
                    "-",
                    capture.get("publishFailures", "?"),
                    ", ".join(capture.get("spi", {}).get("messageQueues", [])) or "?",
                ],
                [
                    "the sink of MySQL",
                    sink.get("mq", {}).get("type", "?"),
                    sink.get("mq", {}).get("groupId", "?"),
                    sink.get("sink", {}).get("type", "?"),
                    counters(sink).get("handled", "?"),
                    counters(sink).get("poisoned", "?"),
                    counters(sink).get("failures", "?"),
                    ", ".join(sink.get("spi", {}).get("sinks", [])) or "?",
                ],
                [
                    "the group of MySQL",
                    sink.get("mq", {}).get("type", "?"),
                    workload.get("group", "?"),
                    sink.get("sink", {}).get("type", "?"),
                    workload.get("handled", "?"),
                    workload.get("poisoned", "?"),
                    "-",
                    "the sum of the counters of its members",
                ],
                [
                    "the second sink of MySQL",
                    sink2.get("mq", {}).get("type", "?"),
                    sink2.get("mq", {}).get("groupId", "?"),
                    sink2.get("sink", {}).get("type", "?"),
                    counters(sink2).get("handled", "?"),
                    counters(sink2).get("poisoned", "?"),
                    counters(sink2).get("failures", "?"),
                    ", ".join(sink2.get("spi", {}).get("sinks", [])) or "?",
                ],
                [
                    "the sink of PostgreSQL",
                    pg.get("mq", {}).get("type", "?"),
                    pg.get("mq", {}).get("groupId", "?"),
                    pg.get("sink", {}).get("type", "?"),
                    counters(pg).get("handled", "?"),
                    counters(pg).get("poisoned", "?"),
                    counters(pg).get("failures", "?"),
                    ", ".join(pg.get("spi", {}).get("sinks", [])) or "?",
                ],
            ],
        )
    )

    if problems:
        out.append("### The problems\n")
        for problem in problems:
            out.append("- %s" % escape(problem))
        out.append("")
        for name, path in (
            ("the capture", args.capture_log),
            ("the sink of MySQL", args.sink_log),
            ("the second sink of MySQL", args.sink2_log),
            ("the sink of PostgreSQL", args.pg_log),
        ):
            content = tail(path)
            if content:
                out.append("<details><summary>%s</summary>\n" % escape(name))
                out.append("```\n%s\n```\n" % content)
                out.append("</details>\n")

    return "\n".join(out), problems


def main():
    parser = argparse.ArgumentParser(description="the summary report of the end-to-end test of the landings")
    parser.add_argument("--checks", default="", help="the file of the checks of the test")
    parser.add_argument("--source", default="", help="the rows of the source table")
    parser.add_argument("--mysql", default="", help="the rows of the MySQL destination")
    parser.add_argument("--postgresql", default="", help="the rows of the PostgreSQL destination")
    parser.add_argument("--workload", default="", help="the file of the workload of the test")
    parser.add_argument("--capture-status", default="", help="the /status of the capture")
    parser.add_argument("--sink-status", default="", help="the /status of the sink of MySQL")
    parser.add_argument(
        "--sink2-status", default="", help="the /status of the second sink of MySQL")
    parser.add_argument("--pg-status", default="", help="the /status of the sink of PostgreSQL")
    parser.add_argument("--capture-log", default="", help="the log of the capture")
    parser.add_argument("--sink-log", default="", help="the log of the sink of MySQL")
    parser.add_argument(
        "--sink2-log", default="", help="the log of the second sink of MySQL")
    parser.add_argument("--pg-log", default="", help="the log of the sink of PostgreSQL")
    parser.add_argument("--out", default="", help="the report file")
    parser.add_argument("--summary", default="", help="the GitHub job summary file")
    args = parser.parse_args()

    report, problems = build_report(args)

    print(report)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(report + "\n")
    if args.summary:
        with open(args.summary, "a", encoding="utf-8") as f:
            f.write(report + "\n")

    if problems:
        print("\nthe verification failed: %s" % "; ".join(problems), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
