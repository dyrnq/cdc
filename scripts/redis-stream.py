#!/usr/bin/env python3
"""A tiny Redis client that speaks RESP directly.

The end-to-end scripts have to look into the streams that the capture writes into (and into the
hashes that the Redis backend of the HA mode stores the offset in), but neither redis-cli nor
redis-py is installed on the machines that run them (the CI runner has neither either). So the
few commands that the scripts need are spoken over the socket here.

    redis-stream.py stream --key flink.demo.t_order    # the body of every entry of a stream
    redis-stream.py hget   --key cdc:offset:... --field epoch
    redis-stream.py del    --key cdc:offset:...        # the keys of the previous run
    redis-stream.py xadd   --key flink.demo.t_order --body '...' --header cdc.db=demo
    redis-stream.py xreadgroup --key flink.demo.t_order --group g --consumer c  # the ids
    redis-stream.py xack   --key flink.demo.t_order --group g --id 1-0 --id 2-0
    redis-stream.py xpending  --key flink.demo.t_order --group g  # the pending entries
    redis-stream.py xlen     --key flink.demo.t_order  # the number of the entries
    redis-stream.py xgroup   --key flink.demo.t_order --group g  # the state of the group
    redis-stream.py xgroupcreate --key flink.demo.t_order --group g --id 0-0
    redis-stream.py xgroupdel    --key flink.demo.t_order --group g
    redis-stream.py xgrouprace --key flink.demo.t_order --group g --seconds 5
    redis-stream.py xlast    --key flink.demo.t_order  # the id of the last entry
    redis-stream.py ping

The connection is closed after every command, the scripts call it once per check.
"""

import argparse
import socket
import sys
import time


class RedisError(Exception):
    """An error reply of the server (or a broken protocol)."""


def encode_command(*args):
    """Encode a command as an array of bulk strings (RESP)."""
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        if isinstance(arg, str):
            arg = arg.encode("utf-8")
        out.append(b"$%d\r\n" % len(arg))
        out.append(arg)
        out.append(b"\r\n")
    return b"".join(out)


class Connection:
    """A connection to a Redis that speaks RESP."""

    def __init__(self, host, port, username, password, database, timeout):
        self.sock = socket.create_connection((host, port), timeout)
        self.sock.settimeout(timeout)
        self.auth(username, password)
        if database:
            self.command("SELECT", str(database))

    def auth(self, username, password):
        if password:
            if username:
                self.command("AUTH", username, password)
            else:
                self.command("AUTH", password)

    def command(self, *args):
        """Send a command and read its reply."""
        self.sock.sendall(encode_command(*args))
        return self.read_reply()

    def read_reply(self):
        line = self.read_line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode("utf-8", "replace")
        if kind == b"-":
            raise RedisError(rest.decode("utf-8", "replace"))
        if kind == b":":
            return int(rest)
        if kind == b"$":
            length = int(rest)
            if length < 0:
                return None
            data = self.read(length)
            self.read(2)  # the CRLF of the reply
            return data.decode("utf-8", "replace")
        if kind == b"*":
            count = int(rest)
            if count < 0:
                return None
            return [self.read_reply() for _ in range(count)]
        raise RedisError("unknown reply type: %r" % line)

    def read_line(self):
        line = b""
        while not line.endswith(b"\r\n"):
            char = self.sock.recv(1)
            if not char:
                raise RedisError("the connection was closed by the server")
            line += char
        return line[:-2]

    def read(self, length):
        data = b""
        while len(data) < length:
            chunk = self.sock.recv(length - len(data))
            if not chunk:
                raise RedisError("the connection was closed by the server")
            data += chunk
        return data

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=["stream", "hget", "del", "xadd", "xreadgroup", "xack", "xpending", "xlen", "xgroup",
                 "xgroupcreate", "xgroupdel", "xgrouprace", "xlast", "ping"])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--username", default="")
    parser.add_argument("--password", default="")
    parser.add_argument("--database", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--key", default=[], action="append", help="the key, it can be repeated")
    parser.add_argument("--field", default="body", help="the field of an entry that is printed")
    parser.add_argument("--body", default="", help="the body of the entry (xadd)")
    parser.add_argument("--message-key", default="", help="the key of the message (xadd)")
    parser.add_argument(
        "--header", default=[], action="append", help="a header of the message, name=value (xadd)")
    parser.add_argument("--group", default="", help="the consumer group (xreadgroup)")
    parser.add_argument(
        "--group-old",
        default="",
        help="the consumer group that consumes everything (xgrouprace): the trimming has its"
        " entries to drop while the group of the round waits for them")
    parser.add_argument(
        "--id",
        default=[],
        action="append",
        help="the id of an entry: the position a group starts at (xgroupcreate), the entry that is"
        " acknowledged (xack); it can be repeated")
    parser.add_argument(
        "--consumer", default="", help="the name of the consumer inside the group (xreadgroup)")
    parser.add_argument(
        "--count", type=int, default=10, help="the number of the entries that are read (xreadgroup)")
    parser.add_argument(
        "--seconds",
        type=float,
        default=5.0,
        help="how long the race between the trimming and the creation of the group lasts"
        " (xgrouprace)")
    return parser.parse_args(argv)


def main(argv):
    args = parse_args(argv)
    try:
        connection = Connection(
            args.host, args.port, args.username, args.password, args.database, args.timeout)
    except OSError as e:
        print("the Redis is not reachable on %s:%s (%s)" % (args.host, args.port, e), file=sys.stderr)
        return 2

    try:
        if args.command == "ping":
            print(connection.command("PING"))
            return 0
        if args.command == "hget":
            value = connection.command("HGET", args.key[0], args.field)
            if value is not None:
                print(value)
            return 0
        if args.command == "del":
            keys = [k for k in (args.key or []) if k]
            if keys:
                connection.command("DEL", *keys)
            return 0
        if args.command == "xadd":
            # the fields of an entry of the queue: the body, the key of the message and every
            # header of the message (the same way the producer writes them)
            fields = []
            if args.message_key:
                fields.extend(["key", args.message_key])
            for header in args.header:
                name, _, value = header.partition("=")
                if name:
                    fields.extend([name, value])
            fields.extend(["body", args.body])
            entry_id = connection.command("XADD", args.key[0], "*", *fields)
            print(entry_id)
            return 0
        if args.command == "xreadgroup":
            # The entries are delivered to the consumer and stay in the pending list of the group:
            # they are delivered again when another consumer claims them. The ids of the entries
            # that were read come out, one per line.
            entries = connection.command(
                "XREADGROUP",
                "GROUP",
                args.group,
                args.consumer,
                "COUNT",
                str(args.count),
                "STREAMS",
                args.key[0],
                ">",
            ) or []
            for stream in entries:
                if len(stream) < 2:
                    continue
                for entry in stream[1]:
                    print(entry[0])
            return 0
        if args.command == "xack":
            # the acknowledgement of the entries that a consumer has read: they leave the
            # pending list of the group
            if args.id:
                connection.command("XACK", args.key[0], args.group, *args.id)
            return 0
        if args.command == "xgroupcreate":
            # the group of the consumers of the stream: the id is the position it starts at
            # ("0-0" reads the entries that are already there, "$" the ones that come)
            position = args.id[0] if args.id else "0-0"
            connection.command("XGROUP", "CREATE", args.key[0], args.group, position, "MKSTREAM")
            return 0
        if args.command == "xgroupdel":
            # the group is destroyed: the entries that it had read are not pending any more
            connection.command("XGROUP", "DESTROY", args.key[0], args.group)
            return 0
        if args.command == "xgrouprace":
            # The race between the trimming of the producer and the creation of a consumer
            # group: the group is created (at the first entry), read and destroyed, over and
            # over again, and the number of the entries that it reads is compared with the
            # number of the entries that the stream held when it was created. A group that
            # reads less than that misses an entry: the trimming dropped an entry that the
            # group had to read.
            #
            # The group of the round consumes what it reads, and so does the old group: the
            # entries that they have consumed may be dropped by the trimming, so the trimming
            # has something to drop while the group of the round is waiting for its entries.
            #
            # The two numbers are printed: the number of the rounds and the smallest
            # difference (a negative one is a lost entry).
            deadline = time.time() + args.seconds
            rounds = 0
            worst = 0
            old = args.group_old or (args.group + "-old")
            while time.time() < deadline:
                # The old group consumes everything: the entries that it has consumed may be
                # dropped by the trimming, so the trimming has something to drop.
                old_entries = connection.command(
                    "XREADGROUP",
                    "GROUP",
                    old,
                    args.consumer or "race",
                    "COUNT",
                    str(args.count),
                    "STREAMS",
                    args.key[0],
                    ">",
                ) or []
                old_ids = []
                for stream in old_entries:
                    if len(stream) >= 2:
                        for entry in stream[1]:
                            old_ids.append(entry[0])
                if old_ids:
                    connection.command("XACK", args.key[0], old, *old_ids)
                try:
                    connection.command("XGROUP", "DESTROY", args.key[0], args.group)
                except RedisError:
                    pass
                try:
                    connection.command("XGROUP", "CREATE", args.key[0], args.group, "0-0", "MKSTREAM")
                except RedisError:
                    # the group could not be created: the round is skipped, a group that does
                    # not exist cannot be compared with the stream
                    continue
                # The length of the stream is read after the creation of the group: an entry
                # that was dropped before the group existed is not an entry that the group
                # misses.
                before = connection.command("XLEN", args.key[0]) or 0
                entries = connection.command(
                    "XREADGROUP",
                    "GROUP",
                    args.group,
                    args.consumer or "race",
                    "COUNT",
                    str(args.count),
                    "STREAMS",
                    args.key[0],
                    ">",
                ) or []
                read = 0
                ids = []
                for stream in entries:
                    if len(stream) >= 2:
                        read += len(stream[1])
                        for entry in stream[1]:
                            ids.append(entry[0])
                if read - before < worst:
                    worst = read - before
                if ids:
                    connection.command("XACK", args.key[0], args.group, *ids)
                rounds += 1
            print("%d %d" % (rounds, worst))
            return 0
        if args.command == "xpending":
            # The summary of the pending list of the group: [count, min, max, [[consumer, count]]].
            # The count is the number of the entries that have been delivered to a consumer of the
            # group and have not been acknowledged yet.
            summary = connection.command("XPENDING", args.key[0], args.group) or []
            print(summary[0] if len(summary) > 0 else 0)
            return 0
        if args.command == "xlen":
            # The number of the entries of the stream: the number of the messages that were
            # published into it.
            print(connection.command("XLEN", args.key[0]) or 0)
            return 0
        if args.command == "xlast":
            # The id of the last entry of the stream: the position the stream is at. The reply of
            # XINFO STREAM is a flat list of names and values, one after the other (the values
            # of the last entries are lists of their own).
            info = connection.command("XINFO", "STREAM", args.key[0]) or []
            for i, item in enumerate(info):
                if item == "last-generated-id" and i + 1 < len(info):
                    print(info[i + 1])
                    return 0
            print("")
            return 0
        if args.command == "xgroup":
            # The state of the consumer group of the stream: the last entry that was delivered to
            # it (the position of the group), the number of the entries that wait for their
            # acknowledgement and the number of the consumers that are in it.
            groups = connection.command("XINFO", "GROUPS", args.key[0]) or []
            for group in groups:
                # the reply of a group is a flat list: the name of a field and its value, one
                # after the other
                info = {}
                for i in range(0, len(group) - 1, 2):
                    info[group[i]] = group[i + 1]
                if args.group and info.get("name") != args.group:
                    continue
                print(" ".join([
                    str(info.get("name", "")),
                    str(info.get("last-delivered-id", "")),
                    str(info.get("pending", 0)),
                    str(info.get("consumers", 0)),
                    str(info.get("entries-read", 0)),
                ]))
            return 0
        # the entries of a stream: [id, [field, value, ...]]
        entries = connection.command("XRANGE", args.key[0], "-", "+") or []
        for entry in entries:
            fields = entry[1] if len(entry) > 1 else []
            for i in range(0, len(fields) - 1, 2):
                if fields[i] == args.field:
                    print(fields[i + 1])
                    break
        return 0
    except RedisError as e:
        print("the Redis refused the command: %s" % e, file=sys.stderr)
        return 1
    finally:
        connection.close()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
