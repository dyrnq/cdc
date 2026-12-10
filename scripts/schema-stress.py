#!/usr/bin/env python3
"""Fires the schema endpoint of the capture at the same time, from many threads.

The connection of the metadata of the source is shared by the binlog thread and by the threads of
the management endpoints: a JDBC connection that is used by two threads at the same time mixes
the two statements up, so the answer of the endpoint can hold the columns of another table.

The requests are fired at the same instant (a barrier), so that the threads read the metadata of
the source at the same time. The cache of the schemas is emptied before every round, so that the
schema of every table is read again.

Usage:
  schema-stress.py <port> <db> <table:column,...> <requests per table> <rounds>

The exit code is 0 when every answer holds the column of the table it was asked for, 1 otherwise.
The answers that are wrong are printed.
"""

import sys
import threading
import urllib.error
import urllib.request

TIMEOUT = 60


def fire(url):
    try:
        with urllib.request.urlopen(url, timeout=TIMEOUT) as answer:
            return answer.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001 - the error is the result of the test
        return "ERROR: %s" % exc


def main():
    if len(sys.argv) != 6:
        print(__doc__)
        return 2
    port, db, wanted, per_table, rounds = (
        sys.argv[1],
        sys.argv[2],
        sys.argv[3],
        int(sys.argv[4]),
        int(sys.argv[5]),
    )
    tables = []
    for item in wanted.split(","):
        if not item:
            continue
        table, _, column = item.partition(":")
        tables.append((table, column))

    broken = 0
    for _ in range(rounds):
        # the cache is emptied: the schemas have to be read again
        fire("http://127.0.0.1:%s/reload-schema" % port)
        barrier = threading.Barrier(per_table * len(tables))
        results = []
        lock = threading.Lock()

        def one(table, column):
            url = "http://127.0.0.1:%s/schema?db=%s&table=%s" % (port, db, table)
            barrier.wait()
            body = fire(url)
            with lock:
                results.append((table, column, body))

        threads = []
        for table, column in tables:
            for _ in range(per_table):
                thread = threading.Thread(target=one, args=(table, column))
                threads.append(thread)
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        for table, column, body in results:
            if '"name":"%s"' % column not in body:
                broken += 1
                print("the answer of %s does not hold the column %s: %s" % (table, column, body[:300]))
        print("round: %d requests, %d broken" % (len(results), broken))

    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
