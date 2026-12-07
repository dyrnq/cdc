#!/usr/bin/env python3
"""
The verifier of the jars that travel together in one distribution.

The distribution of the release puts the application and all of its add-ons into one directory,
and the launcher puts them all on the same classpath. A classpath holds one class per name: when
two jars carry the same class and the bytes differ, the version that wins depends on the order in
which the JVM expands the wildcard of the classpath - an order the specification does not fix. The
winner is then a matter of luck, and the loser is a class that was compiled against another
version of a library (a `NoSuchMethodError`, a native library that does not match its classes).

This script compares the jars with each other: it reports every class that is in two jars and
whose bytes differ. The versions of the libraries that several add-ons share are pinned in the
pom of the parent, so the duplicates have to be identical - the script is the proof of it.

Usage:
    check-distribution.py <jar> [<jar>...] [--directory <dir>]

The exit code is 0 when the jars do not conflict and 1 when they do.
"""

import argparse
import hashlib
import os
import sys
import zipfile
from collections import OrderedDict, defaultdict

# The entries that are compared: the classes and the native libraries. The resources are not
# compared: the service files are meant to be merged (the service loader reads all of them), and
# the licenses and the notices of the libraries are allowed to differ.
COMPARED_SUFFIXES = (".class", ".so", ".dll", ".dylib", ".jnilib")

# The module descriptors are not compared: every library has its own, they are only read when the
# jar is used as a module (and this project runs on the classpath).
IGNORED_ENTRIES = ("module-info.class",)

# The number of path segments that name the library of a class: io/netty/handler, com/google/common.
PACKAGE_SEGMENTS = 3


def digest(jar, name):
    """The md5 of an entry of a jar."""
    with jar.open(name) as handle:
        return hashlib.md5(handle.read()).hexdigest()


def collect(paths):
    """The jars to compare, in the order they are given."""
    jars = []
    for path in paths:
        if os.path.isdir(path):
            for name in sorted(os.listdir(path)):
                if name.endswith(".jar"):
                    jars.append(os.path.join(path, name))
        elif path.endswith(".jar"):
            jars.append(path)
        else:
            print("not a jar: %s" % path, file=sys.stderr)
    return jars


def read_jar(path):
    """The digest of every class of a jar, by name."""
    entries = OrderedDict()
    with zipfile.ZipFile(path) as jar:
        for info in jar.infolist():
            if info.is_dir():
                continue
            if not info.filename.endswith(COMPARED_SUFFIXES):
                continue
            if info.filename.endswith(IGNORED_ENTRIES):
                continue
            entries[info.filename] = digest(jar, info.filename)
    return entries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="+", help="the jars, or the directories that hold them")
    parser.add_argument(
        "--quiet", action="store_true", help="print only the conflicts, not the summary of the duplicates"
    )
    args = parser.parse_args()

    jars = collect(args.paths)
    if len(jars) < 2:
        print("nothing to compare: %d jar(s)" % len(jars), file=sys.stderr)
        return 0

    contents = OrderedDict()
    for jar in jars:
        contents[jar] = read_jar(jar)

    # Where every class lives, and with which bytes.
    where = defaultdict(list)
    for jar, entries in contents.items():
        for name, md5 in entries.items():
            where[name].append((jar, md5))

    duplicated = 0
    conflicts = OrderedDict()
    for name, holders in where.items():
        if len(holders) < 2:
            continue
        duplicated += 1
        digests = set(md5 for _, md5 in holders)
        if len(digests) > 1:
            conflicts[name] = holders

    if not args.quiet:
        print("the jars compared: %d" % len(jars))
        for jar in jars:
            print("  %-60s %7d classes" % (os.path.basename(jar), len(contents[jar])))
        print("the classes that are in more than one jar: %d" % duplicated)
        print("the classes that differ between the jars: %d" % len(conflicts))

    if not conflicts:
        print("OK: the jars do not conflict, the duplicates are identical")
        return 0

    # The report, grouped by the library the class belongs to.
    print("")
    print("CONFLICT: the same class with different bytes in the jars:")
    by_package = defaultdict(list)
    for name, holders in conflicts.items():
        package = "/".join(name.split("/")[:PACKAGE_SEGMENTS])
        by_package[package].append((name, holders))
    for package, entries in sorted(by_package.items(), key=lambda item: -len(item[1])):
        jars_of_package = sorted(set(os.path.basename(jar) for _, holders in entries for jar, _ in holders))
        print("  %-50s %5d classes   %s" % (package, len(entries), ", ".join(jars_of_package)))
    print("")
    for name, holders in list(conflicts.items())[:20]:
        print("  %s" % name)
        for jar, md5 in holders:
            print("      %s  %s" % (md5, os.path.basename(jar)))
    if len(conflicts) > 20:
        print("  ... and %d more" % (len(conflicts) - 20))
    return 1


if __name__ == "__main__":
    sys.exit(main())
