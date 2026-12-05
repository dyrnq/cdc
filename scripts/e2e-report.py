#!/usr/bin/env python3
"""
The verifier and the summary report of the chaos end-to-end test.

It compares the **source of truth** (the final state of the table in the source database) with
the state that the **sink landed** (reconstructed from the messages the sink handled), and it
renders a markdown summary of the whole run.

The comparison is the point of the test: the capture may deliver at-least-once (a row can be
delivered twice around a failover), but it must not lose a row and it must not deliver a row
that the source does not have anymore.

Usage:
    e2e-report.py --sink-log sink.log --source-tsv source.tsv --columns id,order_no,amount,qty,note \
                  --capture-status capture.json --sink-status sink.json \
                  --chaos-log chaos.log --stats stats.env --out report.md

A run may land several tables, and the logs of several sinks: the state of every table is kept
apart, so the tables can be compared one by one (--table, --sink-table and --source-tsv-sink).

The exit code is 0 when the verification passed and 1 when it did not.
"""

import argparse
import json
import os
import re
import sys
from collections import Counter, OrderedDict
from decimal import Decimal, InvalidOperation

# The line the sink logs for every message it handles:
#   [SINK] topic=... op=insert db=... table=... key=... ts=... row={...}
# A DDL carries the statement between "ddl=" and "row=".
# An update that carries the image of the row before the change also carries the key of that
# image, between "ts=" and "ddl=":
#   [SINK] topic=... op=update_after db=... table=... key=2 ts=... before_key=1 row={...}
FIELD = re.compile(r"(\w+)=(\S*)")

# The line the capture logs when the rows of a position cannot be decoded:
#   SEVERE: the rows of demo.t_order cannot be decoded, the capture is blocked and the connection is cut: ...
BLOCKED = "cannot be decoded, the capture is blocked"


def count_blocked(paths):
    """Counts the times the capture was blocked on rows it cannot decode, in the logs of the capture.

    The counters of the capture are the ones of the process that is running at the end of the
    run: a replica that was restarted in the meantime has lost them, the logs keep them.

    :param paths: the log files
    :return: the number of the blocked rows
    """
    total = 0
    for path in paths:
        try:
            with open(path, errors="replace") as handle:
                for line in handle:
                    if BLOCKED in line:
                        total += 1
        except OSError:
            continue
    return total


def parse_sink_line(line):
    """Parses one line of the sink log.

    :param line: the line
    :return: the message or None when the line is not a sink line
    """
    marker = "[SINK] "
    if marker not in line:
        return None
    body = line.split(marker, 1)[1].rstrip("\n")
    index = body.rfind(" row=")
    if index < 0:
        return None
    row_json = body[index + len(" row=") :].strip()
    head = body[:index]
    ddl = ""
    ddl_at = head.find(" ddl=")
    if ddl_at >= 0:
        ddl = head[ddl_at + len(" ddl=") :]
        head = head[:ddl_at]
    fields = dict(FIELD.findall(head))
    key = fields.get("key")
    if key in (None, "", "null"):
        key = None
    before_key = fields.get("before_key")
    if before_key in (None, "", "null"):
        before_key = None
    try:
        row = json.loads(row_json) if row_json else {}
    except ValueError:
        row = {}
    if not isinstance(row, dict):
        row = {}
    return {
        "topic": fields.get("topic", ""),
        # the op of the enum: the update of a row is published as UPDATE_AFTER
        "op": "update" if fields.get("op", "") == "update_after" else fields.get("op", ""),
        "db": fields.get("db", ""),
        "table": fields.get("table", ""),
        "key": key,
        # the key of the row before the change: it is the identity the update replaces
        "before_key": before_key,
        "ts": fields.get("ts", ""),
        "ddl": ddl,
        "row": row,
    }


def read_sink_log(paths):
    """Reads the logs of the sinks and reconstructs the state they landed.

    The messages of a table arrive in the order of the binlog, so the last message of a key
    decides its state: an insert or an update overwrites it, a delete removes it.

    An update whose row changed its identity (its primary key changed) is landed in two steps:
    the row of the old identity is removed, then the new row is written. The message carries
    the key of the old identity, so the state follows the destination.

    The state of every table is kept apart: the tables of a run do not have the same keys, and
    the sinks of a run may land the tables of the capture at the same time (the members of a
    consumer group land the tables they share, one table each).

    :param paths: the log files
    :return: the state of every table, the counters, the DDL statements and the re-deliveries
    """
    states = OrderedDict()
    counters = Counter()
    ddl_statements = []
    duplicates = 0
    # the last message of every key, a repeated one is a re-delivery (at-least-once)
    last = {}
    for path in paths:
        if not os.path.exists(path):
            continue
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                message = parse_sink_line(line)
                if message is None:
                    continue
                op = message["op"]
                counters[op] += 1
                if op == "ddl":
                    ddl_statements.append(message["ddl"])
                    continue
                key = message["key"]
                if key is None:
                    continue
                table = message["table"]
                state = states.setdefault(table, OrderedDict())
                before_key = message["before_key"]
                fingerprint = (op, before_key, json.dumps(message["row"], sort_keys=True))
                if last.get((table, key)) == fingerprint:
                    duplicates += 1
                last[(table, key)] = fingerprint
                if op == "delete":
                    state.pop(key, None)
                elif op in ("insert", "update", "update_after"):
                    if before_key and before_key != key:
                        # the row changed its identity: the row of the old identity is gone
                        state.pop(before_key, None)
                    state[key] = message["row"]
    return states, counters, ddl_statements, duplicates


def select_state(states, table):
    """The state of the table of a comparison.

    :param states: the state of every table
    :param table: the name of the table, empty for every table at once
    :return: the state
    """
    if not table:
        merged = OrderedDict()
        for state in states.values():
            merged.update(state)
        return merged
    return states.get(table, OrderedDict())


def compare(source, state, columns):
    """Compares the state of the source with the state that the sink landed.

    :param source: the state of the source
    :param state: the state that the sink landed
    :param columns: the compared columns
    :return: the missing keys, the extra keys and the rows that differ
    """
    missing = [k for k in source if k not in state]
    extra = [k for k in state if k not in source]
    mismatched = []
    for key, row in source.items():
        landed = state.get(key)
        if landed is None:
            continue
        for column in columns:
            if not same(row.get(column), landed.get(column)):
                mismatched.append((key, column, row.get(column), landed.get(column)))
                break
    return missing, extra, mismatched


def normalize(value):
    """Normalizes a value so that the two sides can be compared.

    :param value: the value
    :return: the normalized value
    """
    if value is None:
        return None
    text = str(value).strip()
    if text == "" or text.upper() == "NULL":
        return None
    return text


def same(left, right):
    """Whether two values are equal (numbers are compared as numbers).

    :param left: the first value
    :param right: the second value
    :return: whether they are equal
    """
    left = normalize(left)
    right = normalize(right)
    if left is None or right is None:
        return left is None and right is None
    try:
        return Decimal(left) == Decimal(right)
    except InvalidOperation:
        return left == right


def read_source_tsv(path, columns):
    """Reads the final state of the source table.

    :param path: the file (tab separated: the key, then the columns)
    :param columns: the compared columns
    :return: the state, the key -> row mapping
    """
    state = OrderedDict()
    if not os.path.exists(path):
        return state
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            parts = line.split("\t")
            key = parts[0]
            row = {}
            for i, column in enumerate(columns):
                row[column] = parts[i + 1] if i + 1 < len(parts) else None
            state[key] = row
    return state


def read_json(path):
    """Reads a JSON file, an empty dict when it is missing or broken."""
    if not path or not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (ValueError, OSError):
        return {}


def read_stats(path):
    """Reads the "key=value" statistics of the workload."""
    stats = {}
    if not path or not os.path.exists(path):
        return stats
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            stats[key.strip()] = value.strip()
    return stats


def read_chaos(path):
    """Reads the chaos log: one "action<TAB>detail" line per event."""
    events = []
    if not path or not os.path.exists(path):
        return events
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            parts = line.split("\t", 1)
            events.append((parts[0], parts[1] if len(parts) > 1 else ""))
    return events


def failover_required(args):
    """Whether a failover has to have happened during the run.

    The chaos test always kills the leader, so a failover is expected there. A test that does
    not use the chaos (a cell of the matrix without the HA mode, for instance) expects none.

    :param args: the arguments of the program
    :return: whether a failover is required
    """
    mode = getattr(args, "failover_required", "auto")
    if mode == "yes":
        return True
    if mode == "no":
        return False
    # "auto": the chaos log is the sign that the run was supposed to fail over
    return bool(args.chaos_log)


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


def number(value, default=0):
    """Parses a number, the default when it does not parse."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def build_report(args, states, counters, ddl_statements, duplicates, source, capture, sink, stats, events):
    """Renders the whole report.

    :return: the markdown and the list of the problems
    """
    problems = []

    state = select_state(states, args.table)
    missing, extra, mismatched = compare(source, state, args.columns)

    # The comparison of the sink side: the members of the group of the sink land the table of
    # the sink side, and the order in which they land it does not matter (the group shares the
    # work, and the members of a group do not keep the order of the messages of one key).
    sink_side = None
    if args.sink_table and args.source_tsv_sink:
        sink_source = read_source_tsv(args.source_tsv_sink, args.columns)
        sink_state = select_state(states, args.sink_table)
        sink_missing, sink_extra, sink_mismatched = compare(sink_source, sink_state, args.columns)
        sink_side = {
            "table": args.sink_table,
            "source": sink_source,
            "state": sink_state,
            "missing": sink_missing,
            "extra": sink_extra,
            "mismatched": sink_mismatched,
        }
        if sink_missing:
            problems.append(
                "%d row(s) of the source of the sink side are missing in the sink" % len(sink_missing))
        if sink_extra:
            problems.append(
                "%d row(s) are in the sink side but not in the source of the sink side any more"
                % len(sink_extra))
        if sink_mismatched:
            problems.append(
                "%d row(s) of the sink side differ between the source and the sink"
                % len(sink_mismatched))

    schema_mismatch = number(capture.get("schema", {}).get("mismatch"))
    schema_blocked = number(capture.get("schema", {}).get("blocked"))
    # the counters of the capture belong to the process that is running at the end of the run: a
    # replica that was restarted in the meantime has lost them, the logs keep them
    blocked = count_blocked(getattr(args, "capture_log", None) or [])
    schema_mismatch = max(schema_mismatch, blocked)
    schema_blocked = max(schema_blocked, blocked)
    sink_failures = number(sink.get("counters", {}).get("failures"))
    failovers = number(stats.get("failovers"))
    deaths = number(stats.get("deaths"))
    schema_changes = number(stats.get("schema_changes"))
    ddl_seen = len(ddl_statements)
    row_metadata = stats.get("row_metadata", "")
    row_image = stats.get("row_image", "")

    if missing:
        problems.append("%d row(s) of the source are missing in the sink" % len(missing))
    if extra:
        problems.append("%d row(s) are in the sink but not in the source anymore" % len(extra))
    if mismatched:
        problems.append("%d row(s) differ between the source and the sink" % len(mismatched))
    if schema_mismatch or schema_blocked:
        problems.append(
            "the capture was blocked on %d row(s) that cannot be decoded (mismatch=%d)"
            % (schema_blocked, schema_mismatch))
    if row_metadata and row_metadata != "FULL":
        problems.append(
            "the source does not send the column names of the position (binlog_row_metadata=%s):"
            " the capture cannot rebuild the schema of a position that lies before a DDL" % row_metadata)
    if row_image and row_image != "FULL":
        problems.append(
            "the source does not send the whole row (binlog_row_image=%s):"
            " the landing would overwrite the columns that did not change with NULL" % row_image)
    if sink_failures:
        problems.append("the sink reported %d processing failure(s)" % sink_failures)
    if failovers < 1 and failover_required(args):
        problems.append("no failover happened during the run")
    if deaths:
        problems.append(
            "%d replica(s) died on their own: a capture must not give up on its own" % deaths)
    if any(action == "fault-loop-died" for action, _ in events):
        problems.append(
            "the loop of the faults of the source died: the run is without the faults it was"
            " supposed to inject, and it is not conclusive")
    if any(action == "takeover-sink-failed" for action, _ in events):
        problems.append(
            "the members of the group of the sink did not take over the entries of the member that"
            " died: the messages of the group would be lost")
    if any(action == "position-sink-back" for action, _ in events):
        problems.append(
            "the position of the group of the sink went back: the group would read the stream"
            " again from a position that is behind the one it had")
    if any(action == "restart-sink-failed" for action, _ in events):
        problems.append(
            "a member of the group of the sink did not come back after it was killed")
    if schema_changes and ddl_seen < schema_changes:
        problems.append(
            "the sink saw %d DDL message(s) but %d schema change(s) were made" % (ddl_seen, schema_changes))

    verdict = "PASS" if not problems else "FAIL"

    latency = stats.get("takeover_latency")
    latency_min = stats.get("takeover_min", "?")
    latency_max = stats.get("takeover_max", "?")

    out = []
    out.append("## The end-to-end test of the HA mode\n")
    out.append("**Verdict: %s**\n" % verdict)

    out.append(
        section(
            "The workload",
            [
                ["Item", "Value"],
                ["the duration", "%ss" % stats.get("duration", "?")],
                ["the rows inserted", stats.get("inserted", "?")],
                ["the rows updated", stats.get("updated", "?")],
                ["the rows deleted", stats.get("deleted", "?")],
                ["the schema changes", schema_changes],
                ["the DDL messages the sink saw", ddl_seen],
            ],
        )
    )

    out.append(
        section(
            "The chaos (the jittered failovers)",
            [
                ["Item", "Value"],
                ["the failovers", failovers],
                ["the leader kills (SIGKILL)", stats.get("leader_kills", "?")],
                ["the graceful stops (SIGTERM)", stats.get("graceful_stops", "?")],
                ["the standby restarts", stats.get("standby_restarts", "?")],
                ["the replicas that died on their own", stats.get("deaths", "0")],
                [
                    "the takeover latency (min / avg / max)",
                    "%s / %s / %s s" % (latency_min, latency, latency_max),
                ],
            ],
        )
    )

    if "faults" in stats:
        # the section is only there when the run injected faults (the chaos test does, a cell of
        # the matrix without the fault does not)
        rows = [
            ["Item", "Value"],
            ["the faults", stats.get("faults", "?")],
            ["the network partitions", stats.get("fault_partition", "?")],
            ["the broken connections", stats.get("fault_timeout", "?")],
            ["the slow sources", stats.get("fault_latency", "?")],
            ["the slow links", stats.get("fault_bandwidth", "?")],
        ]
        if "fault_restart" in stats:
            rows.append(["the restarts of the source", stats.get("fault_restart", "?")])
        out.append(section("The faults (the source does not answer)", rows))

    if "sink_kills" in stats:
        # The section is only there when the run killed the members of the group of the sink
        # (the chaos test does, a cell of the matrix does not)
        out.append(
            section(
                "The sink side (the group of the sink)",
                [
                    ["Item", "Value"],
                    ["the rounds of the chaos", stats.get("sink_rounds", "?")],
                    ["the kills of the members", stats.get("sink_kills", "?")],
                    ["the takeovers of the group", stats.get("sink_takeovers", "?")],
                ],
            )
        )

    out.append(
        section(
            "The capture",
            [
                ["Item", "Value"],
                ["the role", capture.get("ha", {}).get("role", "?")],
                ["the epoch", capture.get("ha", {}).get("epoch", "?")],
                ["the offset store", capture.get("ha", {}).get("offsetStore", "?")],
                ["the elector", capture.get("ha", {}).get("elector", "?")],
                ["the schema mismatches", schema_mismatch],
                ["the rows the capture was blocked on", schema_blocked],
                ["the row metadata of the source", row_metadata or "?"],
                ["the row image of the source", row_image or "?"],
                ["the publish failures", number(capture.get("publishFailures"))],
            ],
        )
    )

    out.append(
        section(
            "The sink",
            [
                ["Item", "Value"],
                ["the messages polled", sink.get("counters", {}).get("polled", "?")],
                ["the messages handled", sink.get("counters", {}).get("handled", "?")],
                ["the processing failures", sink_failures],
                [
                    "the messages that could not be decoded",
                    sink.get("counters", {}).get("poisoned", "?"),
                ],
                [
                    "the changes that could not be landed",
                    sink.get("counters", {}).get("skipped", "?"),
                ],
                ["the offset commits", sink.get("counters", {}).get("commits", "?")],
                [
                    "the inserts / updates / deletes",
                    "%s / %s / %s"
                    % (counters.get("insert", 0), counters.get("update", 0), counters.get("delete", 0)),
                ],
                ["the re-deliveries (at-least-once)", duplicates],
            ],
        )
    )

    out.append(
        section(
            "The verification (the source against the sink)",
            [
                ["Item", "Value"],
                ["the rows of the source", len(source)],
                ["the rows the sink landed", len(state)],
                ["the missing rows", len(missing)],
                ["the extra rows", len(extra)],
                ["the rows that differ", len(mismatched)],
            ],
        )
    )

    if sink_side:
        out.append(
            section(
                "The verification of the sink side (the group of the sink)",
                [
                    ["Item", "Value"],
                    ["the table", sink_side["table"]],
                    ["the rows of the source", len(sink_side["source"])],
                    ["the rows the sink landed", len(sink_side["state"])],
                    ["the missing rows", len(sink_side["missing"])],
                    ["the extra rows", len(sink_side["extra"])],
                    ["the rows that differ", len(sink_side["mismatched"])],
                ],
            )
        )

    if problems:
        out.append("### The problems\n")
        for problem in problems:
            out.append("- %s" % problem)
        out.append("")
        if missing[:5]:
            out.append("The first missing keys: %s\n" % ", ".join(missing[:5]))
        if extra[:5]:
            out.append("The first extra keys: %s\n" % ", ".join(extra[:5]))
        if mismatched[:5]:
            out.append(
                "The first rows that differ: %s\n"
                % ", ".join("%s.%s (%s != %s)" % m for m in mismatched[:5])
            )
        if sink_side:
            if sink_side["missing"][:5]:
                out.append(
                    "The first missing keys of the sink side: %s\n"
                    % ", ".join(sink_side["missing"][:5])
                )
            if sink_side["extra"][:5]:
                out.append(
                    "The first extra keys of the sink side: %s\n"
                    % ", ".join(sink_side["extra"][:5])
                )
            if sink_side["mismatched"][:5]:
                out.append(
                    "The first rows of the sink side that differ: %s\n"
                    % ", ".join("%s.%s (%s != %s)" % m for m in sink_side["mismatched"][:5])
                )

    if events:
        rows = [["Event", "Detail"]]
        for action, detail in events:
            rows.append([action, detail])
        out.append(section("The chaos log", rows))

    return "\n".join(out), problems


def main():
    parser = argparse.ArgumentParser(description="the summary report of the chaos end-to-end test")
    parser.add_argument(
        "--sink-log", action="append", required=True, help="the log of a sink (it can be repeated)")
    parser.add_argument("--source-tsv", required=True, help="the final state of the source table")
    parser.add_argument("--columns", required=True, help="the compared columns, comma separated")
    parser.add_argument(
        "--table",
        default="",
        help="the table of the comparison (every table of the sink at once when it is empty)")
    parser.add_argument(
        "--sink-table",
        default="",
        help="the table of the comparison of the sink side (the group of the sink)")
    parser.add_argument(
        "--source-tsv-sink", default="", help="the final state of the source table of the sink side")
    parser.add_argument("--capture-status", default="", help="the /status of the capture")
    parser.add_argument(
        "--capture-log",
        action="append",
        default=[],
        help="the log of a capture replica (the rows that the capture could not decode are counted there)",
    )
    parser.add_argument("--sink-status", default="", help="the /status of the sink")
    parser.add_argument("--chaos-log", default="", help="the log of the chaos")
    parser.add_argument(
        "--failover-required",
        choices=("auto", "yes", "no"),
        default="auto",
        help="whether a failover has to have happened (auto: only when a chaos log is given)",
    )
    parser.add_argument("--stats", default="", help="the statistics of the workload")
    parser.add_argument("--out", default="", help="the report file")
    parser.add_argument("--summary", default="", help="the GitHub job summary file")
    args = parser.parse_args()
    args.columns = [c.strip() for c in args.columns.split(",") if c.strip()]

    states, counters, ddl_statements, duplicates = read_sink_log(args.sink_log)
    source = read_source_tsv(args.source_tsv, args.columns)
    capture = read_json(args.capture_status)
    sink = read_json(args.sink_status)
    stats = read_stats(args.stats)
    events = read_chaos(args.chaos_log)

    report, problems = build_report(
        args, states, counters, ddl_statements, duplicates, source, capture, sink, stats, events)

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
