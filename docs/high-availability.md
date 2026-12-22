# High availability (leader election)

The HA mode: the leader election, the backends of it, the fencing token and the takeover. The
overview of the project is in the [readme](../README.md).

The binlog dump of a MySQL instance is **one ordered stream**: it cannot be sharded, so only one
capture process may read it at a time. But the capture process itself is a single point of failure —
when it dies, nothing captures until it comes back.

The HA mode solves this: **several replicas of the same capture job are deployed, they compete for
the lock of the coordination database, and exactly one of them captures.** The others wait in
standby and take over within seconds when the leader dies.

```text
  replica A ─┐
              ├──► GET_LOCK('cdc-capture:10.0.0.9:3306') ──► the winner captures the stream
  replica B ─┘            │                                     the others poll every retry-interval
                           └── the lock is released automatically when the connection dies
```

(the lock of MySQL is shown here; PostgreSQL offers the same semantics with its advisory lock,
see [the JDBC backend](#the-jdbc-backend))

**The capture ships without any HA backend**: the fat jar contains the file offset storage and
nothing else, so a default deployment captures alone and stores its offset in a local file. The
backends are **add-on jars** — `cdc-ha-jdbc` for the JDBC databases, `cdc-ha-zookeeper` for
ZooKeeper — that are dropped into the `lib/` directory next to the jar:

```text
  cdc-capture/
    cdc-capture.jar          the capture (the file offset storage, no election)
    lib/
      cdc-ha-jdbc.jar        ← the JDBC backend: the advisory lock + the shared table
```

The launcher puts that directory on the classpath and the capture finds the backends with the
`ServiceLoader`. Asking for a backend whose jar is not there fails at startup with the list of the
types that **are** on the classpath, instead of capturing alone without noticing.

## When the HA mode is on

The mode is on **as soon as a leader election is configured**: `ha.elector=jdbc` (or `zookeeper`,
or any other implementation) means "the replicas of this job elect one leader among them", so the
capture competes for the lock instead of capturing right away. There is no second switch to
remember, and the backends of the SPI do not have to be enabled one by one.

`ha.enabled` is still there to force the decision: `true` turns the mode on (the named lock of the
source MySQL when no backend is configured), `false` turns it off even when an election is
configured. It is not set by default, so the rule above applies.

Why the election and not the shared offset storage? A shared offset storage alone does not mean
that several replicas are deployed — a single instance may use it too, to keep the offset outside of
the container. The election is the explicit statement. The distinction matters, because the default
name of the lock is derived from the address of the source: two **different** jobs on the same
source MySQL would compete for the same lock, and the loser would wait in standby forever. Deriving
the mode from the election keeps that constraint inside the deployments that asked for it.

## The identity of the stream

Everything that belongs to one stream is named after it: the row of the shared offset
(`source_id`), the path of the znode, the key of the Redis hash, and the lock of the election.

The name is `cdc.capture.stream-id`. Empty (the default) means `<host>:<port>` of the source.
**The address of the source is a bad identity**, for two reasons:

- the source moves (another host, another port, another name for the same database, a failover of
  the MySQL itself): the capture looks for the offset of another stream, it does not find it, and
  it starts at the **current position of the source** — the increments of the window are lost
  without a trace;
- two tasks of the same source (another set of tables, another environment) share the address, so
  they would share the offset as well: the second one continues where the first one stopped, and
  its own window is skipped.

So the identity is written down, and it is a **contract**: changing it means another stream (another
offset, another lock). When the source of a stream moves, the identity stays the same and the
offset follows it:

```yaml
cdc:
  capture:
    # the name of the stream; it stays the same when the source moves
    stream-id: orders
```

```bash
# the same stream, another address of the source: the offset is found
./bin/cdc-capture --cdc.capture.stream-id=orders --cdc.capture.mysql.host=10.0.0.10 ...
```

**A missing offset is the decision of the operator**: an empty storage is the first start of a
capture, but it is also what a storage that was emptied looks like, and what the storage of
another stream looks like. The capture cannot tell the two apart, so `cdc.capture.offset-missing-policy`
says what a missing offset means:

- `latest` (the default): the capture starts at the current position of the source — the increments
  of the window are lost, which is what a first start wants;
- `fail`: the capture refuses to start and says that the offset of the stream is missing: the
  stream is a known one, and its offset has to be restored (or the stream has to be renamed).

```yaml
cdc:
  capture:
    # the stream is a known one: its offset has to be there
    offset-missing-policy: fail
```

`fail` is the counterpart of `offset-corrupt-policy` (a storage that holds an offset that cannot be
read): one is "the record is broken", the other one is "the record is not there".

The name of the lock of the election is derived from the identity of the stream
(`cdc-capture:<stream-id>`): the replicas of one job elect one leader among them, and a job that
has an identity of its own has a lock of its own.

## The JDBC backend

The capture already depends on the source MySQL, so no extra infrastructure (etcd / ZooKeeper) is
needed to coordinate through it. The named lock of MySQL (`GET_LOCK(name, timeout)`) is a
**connection scoped** lock: it is released automatically when the connection is closed or broken —
exactly the lease semantics a failover needs (a crashed leader releases the lock without any
cleanup). The implementation is in the add-on jar `cdc-ha-jdbc`, which has to be in the `lib/`
directory of the capture.

The leader verifies the lock periodically (`IS_USED_LOCK()` vs `CONNECTION_ID()`): the lock has to be
held **by that very connection**. A broken connection means the lock is gone → the leadership is
considered lost.

The lock is scoped to the **session** that took it, and a session that does not talk to the
database any more is closed by the database (`wait_timeout` in MySQL, `idle_session_timeout` in
PostgreSQL 14 and newer). That is what releases the lock of a leader that is **frozen** — a
suspended process, a long garbage collection, a hanging machine: its session is alive, and without
that timeout the standby would wait for ever. The timeout is the **lease** of the backend
(`ha.options.lease-ms`, 10 seconds by default) and it is applied to the connection of the lock
only, not to the connections of the capture.

**The backend is not tied to MySQL.** The same jar works with any JDBC database that offers a
session scoped advisory lock, and **the JDBC URL decides which one is used** — there is no
`dialect=` option to set:

| the JDBC URL                        | the database  | the lock                                              |
| ----------------------------------- | ------------- | ----------------------------------------------------- |
| `jdbc:mysql://…`                    | MySQL         | `GET_LOCK(name, 0)` / `IS_USED_LOCK(name)`            |
| `jdbc:postgresql://…`               | PostgreSQL    | `pg_try_advisory_lock(key)` / `pg_advisory_unlock(key)` |

The detection is done on the **live connection** (`DatabaseMetaData.getDatabaseProductName()`), the
URL is only the fallback, so a URL that is rewritten by a proxy or a connection pool cannot lead to
the wrong dialect. The PostgreSQL advisory lock is keyed by a 64 bit integer, so the name of the
lock is hashed into one (FNV-1a) — the same name always gives the same key, in every replica and in
every JVM.

The offset storage and the election are two separate objects, but they talk to the **same database**
by default: the options of both name the same URL, so the lock and the offset live together.

A ZooKeeper ensemble can be used instead (see [the ZooKeeper alternative](#the-zookeeper-alternative)):
it is the right choice when the deployment already runs one, or when the source MySQL must not carry
the coordination.

## The lease of the leadership

Every backend has a **lease**: the leadership does not last for ever without a renewal, the leader
renews it, and it expires when the renewal does not come. That is what bounds the failover.

| the backend | the lease                                                            | when the leader stops renewing it              |
| ----------- | -------------------------------------------------------------------- | ----------------------------------------------- |
| jdbc        | the timeout of the idle session of the lock (`lease-ms`, 10 s)         | the database closes the session, the lock is gone |
| redis       | the expiry of the key of the lock (`lease-ms`, 10 s)                   | the key disappears, the lock is free             |
| zookeeper   | the timeout of the session of the ensemble (`session-timeout-ms`, 10 s) | the ephemeral node disappears, the lock is free  |

The failover of a **dead** leader is immediate: the session of the lock ends with the process, and
the lock is released with it. The failover of a **frozen** leader (a suspended process, a long
garbage collection, a hanging machine) takes the lease and the interval between two attempts of the
standby: the frozen leader does not renew the lease, and the standby takes over when it expires.
Without a lease, the standby of a frozen leader would wait for ever.

The lease is renewed by the capture, and **on a thread of its own**: the election loop is blocked
while a takeover lasts (it reads the offset, it asks the source for its position, it connects to
the broker), and a takeover that lasts longer than the lease would let a standby in while the
candidate is still taking over — the two would capture the same stream.

**The lease has to be longer than the interval of the capture** — the interval of the check
(`ha.lease-check-interval`, 5 seconds by default) and the interval of a standby
(`ha.retry-interval`, 5 seconds by default): a lease that expires before it is renewed costs the
leadership over and over again, and the stream is interrupted every time. The capture refuses such
a combination at startup instead of losing the leadership every few seconds:

```
The lease of the leadership (5000ms) is not longer than the interval of the capture (5000ms): the
lease expires before it is renewed, and the leadership is lost over and over again. Set
cdc.capture.ha.lease-check-interval and cdc.capture.ha.retry-interval to values that are clearly
shorter than the lease of the backend (cdc.capture.ha.options.lease-ms).
```

## The shared offset

A takeover only works if the new leader continues **exactly where** the old one stopped. A local
file would leave the standby with a stale (or missing) position: it would either replay a part of
the stream or skip a part of it. So the HA mode requires a **shared** offset storage — the one of
the JDBC backend is `offset-store=jdbc`: one row per source in a table of the coordination database
(`offset-store=zookeeper` stores it in a znode instead). The capture checks that the storage is
shared and refuses to start otherwise (a local file would silently break the failover).

```sql
-- MySQL
CREATE DATABASE IF NOT EXISTS cdc;
CREATE TABLE cdc.cdc_offset (
  source_id       VARCHAR(191) NOT NULL,   -- the identity of the stream, "10.0.0.9:3306"
  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
  binlog_position BIGINT       NOT NULL DEFAULT 0,
  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
  event_ts        BIGINT       NOT NULL DEFAULT 0,
  epoch           BIGINT       NOT NULL DEFAULT 0,   -- the term that wrote this offset
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- the fencing token lives in a table of its own: it must not travel with the backup of the offset
CREATE TABLE cdc.cdc_offset_term (
  source_id       VARCHAR(191) NOT NULL,
  epoch           BIGINT       NOT NULL DEFAULT 0,   -- the fencing token
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset TO 'cdc'@'%';
GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset_term TO 'cdc'@'%';
```

```sql
-- PostgreSQL (the same table, the schema replaces the database)
CREATE SCHEMA IF NOT EXISTS cdc;
CREATE TABLE cdc.cdc_offset (
  source_id       VARCHAR(191) NOT NULL,
  binlog_file     VARCHAR(255) NOT NULL DEFAULT '',
  binlog_position BIGINT       NOT NULL DEFAULT 0,
  gtid            VARCHAR(4096) NOT NULL DEFAULT '',
  event_ts        BIGINT       NOT NULL DEFAULT 0,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
);

CREATE TABLE cdc.cdc_offset_term (
  source_id       VARCHAR(191) NOT NULL,
  epoch           BIGINT       NOT NULL DEFAULT 0,
  updated_at      BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (source_id)
);

GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset TO 'cdc';
GRANT SELECT, INSERT, UPDATE ON cdc.cdc_offset_term TO 'cdc';
```

The schema and the tables are created automatically when the account is allowed to
(`offset-options.auto-create=true`); with the grant above the DDL has to be done once by an
administrator. The name of the schema (`cdc`) and of the table (`cdc_offset`) are configurable
(`offset-options.schema` / `offset-options.table`), and so is the name of the table of the terms
(`offset-options.term-table`, `cdc_offset_term` by default).

## The fencing token

Every leadership term gets its own `epoch`, which is bumped when the term starts. The offset is
written with `WHERE epoch = ?`: a leader that has been replaced **cannot** overwrite the offset of
the new leader — the write is rejected and the publisher stops delivering immediately. Without it a
late write of the old leader could move the offset backwards and the new leader would replay a part
of the stream.

**The token lives in a record of its own** (`cdc_offset_term` in the JDBC backend, `cdc:term:<id>`
in Redis, `<path>-term` in ZooKeeper). It has to: an operator who restores the table of the offset
from a backup would restore the epoch of the offset as well, and the leader that was fenced out
would write again (the row would match its epoch) while the real leader would be fenced out in
return. With the token in a record of its own, the restore of the offset does not move it: the
fenced out leader stays fenced out. The check and the write are one operation in every backend (a
subquery in the `UPDATE` of MySQL, a Lua script in Redis, a transaction in ZooKeeper), so a leader
that has been replaced cannot slip in between them.

The condition of the write has to be something that **cannot be reused**. In MySQL and in Redis it
is the epoch of the record of the term, which only grows. In ZooKeeper it is the version of the
znode of the token, and a version can be reused: the version of the data of a znode that was
deleted and created again starts over at zero, so a leader that was replaced would pass the check
again. The term therefore has an identity of its own there (see
[the ZooKeeper alternative](#the-zookeeper-alternative)).

The token only grows. It is bumped by an atomic increment (a `SELECT ... FOR UPDATE` in a
transaction, an `INCR` in a Lua script, a compare-and-set in ZooKeeper), so two candidates that try
to take over at the same time cannot both get the same token. When the record of the term is
created, it starts from the epoch of the offset: the token does not go back when a deployment that
ran an older version is upgraded.

**A storage that was reset is not rebuilt.** The record of the term is there and the record of the
offset is not: the storage has been emptied (or restored) behind the back of the capture. The
capture does not know where it is any more, so it does not write an offset: the write is refused,
the log says what has to be repaired and the delivery stops (the batch is replayed by the next
leader, once the storage is repaired). To start over from the beginning, the record of the term
has to be emptied as well — the window that was lost is lost then.

The token that is stored is visible in `/status` (`ha.storedEpoch`), next to the token of the
process itself (`ha.epoch`). The two tell a lot apart: a standby has no token of its own (`0`),
and a storage that was reset has no token either, while the capture that reads it still holds one.

The term is taken **only when the leadership is still held**. The resolution of the start position
takes a while (the source is queried, the storage is read), and the leadership can be lost in the
middle of it. A process that lost it does not take the term: the epoch it would write is the
fencing token of the storage, and it would fence the leader that took over in the meantime out. The
leadership is checked once more before the pipeline is started, so a process that lost it in the
meantime does not publish rows that the new leader publishes as well.

**The token is only taken by the holder of the lock.** The check of the leadership that happens
before the term is started is not enough on its own: the leadership can be lost in the microseconds
between the check and the bump, and a leader that has been replaced would push the token above the
one of the leader that replaced it — and fence it out. So the lock of the election is checked
*inside* the operation that takes the token, and the two are one operation in every backend: the
lock of Redis is read by the Lua script that bumps the token, the candidate node of ZooKeeper is
checked by the transaction that writes it, and the lock of the database is read inside the
transaction that holds the row of the term. A leader that does not hold the lock any more does not
take the term: the token stays where it is, the leader that replaced it keeps it, and the capture
goes back to standby.

The check is only made when the election and the offset live in the same place (the same Redis and
the same namespace of keys, the same ZooKeeper ensemble, the same database): the lock of one backend
cannot be read from another one. When they live somewhere else, the check is skipped and a warning
says so — the deployment keeps working, it just does not get that extra fence.

## The ZooKeeper alternative

`offset-store=zookeeper` and `ha.elector=zookeeper` move both the election and the shared offset
into a ZooKeeper ensemble. Nothing of the capture changes: the two implementations are found with
the Java SPI like any other one. They live in the module `cdc-ha-zookeeper` (the ZooKeeper backend
of the HA mode), whose jar has to be in the `lib/` directory of the capture.

```yaml
cdc:
  capture:
    ha:
      elector: zookeeper
      lock-name: /cdc/10.0.0.9:3306/election   # the path of the znode
      options:
        connect: 10.0.0.9:2181
        session-timeout-ms: 10000
    offset-store: zookeeper
    offset-options:
      connect: 10.0.0.9:2181
      path: /cdc/10.0.0.9:3306/offset
```

- **the election** uses the standard recipe of ZooKeeper: every candidate creates an *ephemeral
  sequential* znode under the root of the election, and the candidate with the **lowest sequence
  number** is the leader. The node dies with the session of its client, so a crashed leader
  releases the leadership without any cleanup;
- **the shared offset** is one persistent znode that holds the offset and the epoch as JSON. The
  `dataVersion` of the znode is the counterpart of the `WHERE epoch = ?` of MySQL: it is the token
  of a compare-and-set, so a leader that has been replaced cannot overwrite the offset of the new
  one either. The fencing token itself lives in a znode of its own (`<path>-term`), so that the
  restore of the offset does not move it.

```text
  /cdc/10.0.0.9:3306/election/c-0000000001       the leader (ephemeral)
  /cdc/10.0.0.9:3306/election/c-0000000002       a standby (ephemeral)
  /cdc/10.0.0.9:3306/offset                      {"epoch":7,"file":"mysql-bin.000004","position":25969}
  /cdc/10.0.0.9:3306/offset-term                 7   (the fencing token)
  /cdc/10.0.0.9:3306/offset-term/id-3f9c…        7   (the identity of the term)
```

**The term has an identity of its own.** The version of the znode of the token is not enough on its
own: the version of the data of a znode that was deleted and created again starts over at zero, so
a leader that was replaced would pass the check again and would overwrite the offset of the leader
that replaced it (the ABA problem). Every term therefore gets an **identity** — a token that is
never reused, in a znode under the znode of the token. The identity of a term is removed when
another term is taken, in the very transaction that bumps the token, and the check of the identity
is part of the transaction that writes the offset: a leader whose identity is gone is fenced out,
whatever the version of the znode of the token is.

**A deployment that ran the previous version keeps working.** The znode of the token of such a
deployment holds no identity: the version that comes next takes the term above the epoch of the
offset (the token does not go back) and writes the identity of the term it takes. Nothing has to be
migrated by hand.

**The znode of the token holds the identities of the terms.** Deleting it by hand has to delete its
children as well (`deleteall /cdc/10.0.0.9:3306/offset-term` instead of `delete`), and the
deletion is what fences the leader that was holding the term out: it loses its identity and its
writes are refused.

**The nodes are protected** by the ACL of the backend: with a credential (`username` / `auth`), the
znode of the offset and the znodes of the election belong to the user of that credential — and the
parents that the backend creates are protected too, without them an anonymous client would be able
to replace the whole subtree. Without a credential the nodes stay open to everyone, like they were
before. The connection to the ensemble can be encrypted as well (`tls: true`). See
[the security of the connection](../README.md#security-of-the-connection-tls-and-acl).

**The failover of ZooKeeper is slower.** The ephemeral node only disappears when the session of the
dead leader expires, so the takeover takes `session-timeout-ms` (10s by default) — about 10-12s,
against about 1s for the named lock of MySQL. The correctness does not depend on it (the epoch
fencing still holds): the cost is a longer downtime and a few duplicates around the switch
(at-least-once, the sink is idempotent).

A leader that stops **gracefully** is a different case: its node is deleted at once, and the
ZooKeeper backend tells the standby that the candidates changed, so the standby takes over
immediately instead of waiting for its `retry-interval` (see
[the change of the lock is told at once](#the-change-of-the-lock-is-told-at-once)). The same is
true of a leader that crashes: the node of the dead leader disappears when its session expires, and
the standby is told at that moment. The `retry-interval` is the fallback, for the case where the
notification does not come.

## The Redis alternative

`offset-store=redis` and `ha.elector=redis` move both the election and the shared offset into a
Redis. Nothing of the capture changes: the two implementations are found with the Java SPI like any
other one. They live in the module `cdc-ha-redis` (the Redis backend of the HA mode), whose jar has
to be in the `lib/` directory of the capture.

```yaml
cdc:
  capture:
    ha:
      elector: redis
      options:
        host: 10.0.0.9
        port: 6379
        lease-ms: 10000
    offset-store: redis
    offset-options:
      host: 10.0.0.9
      port: 6379
```

- **the election** is a lease: `SET <key> <token> NX PX <lease-ms>` hands the lock to exactly one
  candidate. The token is unique per process and it is checked by the renewal and by the release
  (both are Lua scripts), so a leader that has been replaced can neither renew nor delete the lock
  of the new one. The lease expires by itself, so a crashed leader releases the leadership without
  any cleanup;
- **the shared offset** is one hash (`cdc:offset:<stream-id>`) with the fields `epoch`, `file`,
  `position`, `gtid` and `eventTs`. The write is a compare-and-set in a Lua script: the epoch of
  the hash has to be the one of the term of the leader, otherwise the write is rejected — the same
  fencing as the `WHERE epoch = ?` of MySQL. The token itself lives in a key of its own
  (`cdc:term:<stream-id>`), so that the restore of the offset does not move it.

```text
  cdc:offset:10.0.0.9:3306              a hash: {epoch: 7, file: mysql-bin.000004, position: 25969, ...}
  cdc:term:10.0.0.9:3306                the fencing token (a number)
  cdc:lock:cdc-capture:10.0.0.9:3306     the lease of the leader (a string with a TTL)
```

**The failover of the lease is slower than the one of the named lock of MySQL.** The lock only
becomes free when the lease expires, so the takeover takes `lease-ms` (10s by default) plus the
`retry-interval` of the standby — about 10-15s. The correctness does not depend on it (the epoch
fencing still holds): the cost is a longer downtime and a few duplicates around the switch.

| | the failure detection             | the takeover                              |
| | --------------------------------- | ----------------------------------------- |
| the named lock of MySQL            | the connection breaks              | ~1s                                       |
| the lease of Redis                 | the lease expires                  | `lease-ms` + `retry-interval` (≈10-15s)  |
| the ephemeral nodes of ZooKeeper   | the session expires               | `session-timeout-ms` (≈10-12s)           |

## The change of the lock is told at once

The poll is not the only way the capture learns that the state of the lock changed. The backends
that can watch their election **tell** the capture when it changes, and the capture checks the lock
at once instead of waiting for its next poll:

- the **ZooKeeper** backend watches the nodes of the election. A candidate that joins or leaves is
  told at once, so a standby takes over the leadership of a leader that stopped gracefully
  immediately, and a leader whose node is gone notices it immediately;
- the **JDBC** and the **Redis** backends cannot tell a change, so they keep the poll. It costs
  them nothing: the named lock of MySQL is released as soon as the connection breaks (the session
  of the database is closed by the server), and the lease of Redis is renewed by the poll itself.

The notification **decides nothing**: the capture reads the real state of the election when it wakes
up, so a notification that is repeated, out of order or lost does not change the role of the
process. The poll stays the safety net — a notification that never comes only costs the delay of one
poll interval.

The status tells which of the two the process has: `ha.notifiesChanges` is `true` when the backend
tells the changes of the lock.

## The state of the connection to the backend

The connection to the backend of the election is not the same thing as the leadership, and the two
backends that ship with the CDC do not treat it the same way:

- the **JDBC** backend holds the named lock of a session of the database, and the **Redis** backend
  holds a lease on a key. The server releases that lock as soon as the connection breaks, so the
  failure of the connection is the loss of the leadership: the capture gives it up at its next
  check;
- the **ZooKeeper** backend holds an ephemeral node, and that node stays as long as the session of
  the client stays alive. A broken connection therefore does **not** cost the leadership right away:
  the node is still there, and nobody else can take the leadership while it is there. The backend
  tells the state of its connection, so that the capture knows the difference between:
  - a **disconnection** (`SUSPENDED`, `READ_ONLY`): the session can still be alive, the leadership
    is kept, and the capture says what happened;
  - the **loss of the session** (`LOST`): the node of the candidate is gone with the session, the
    leadership cannot be held any more, and the capture gives it up **at once** instead of waiting
    for its next check.

The capture keeps the leadership while the session can be alive on purpose: the lock is still held,
and giving it up would only stop the capture for the time of the outage and make it take the
leadership again afterwards (a takeover that replays the rows that were already delivered). The
price of that choice is a window in which the old leader may still publish: the session of the
ensemble expires at the same moment on the server, and the client learns about it when it comes
back. The window is bounded by the session timeout, and the **fencing token of the offset** stays
the guard that matters — the offset of a leader that was replaced is refused (see
[the fencing token](#the-fencing-token)).

A connection state never decides the role of the process on its own: the capture reads the real
state of the election when it wakes up, so a state that is repeated, out of order or lost does not
change anything.

The status tells the state of the connection: `ha.connectionState` is `connected`, `disconnected`,
`lost` or `unknown` (`unknown` when the backend does not tell it).

## The configuration

```yaml
cdc:
  capture:
    ha:
      # the election turns the HA mode on by itself, "enabled" is only there to force it
      elector: jdbc           # the implementation of the election (jdbc, zookeeper, ...)
      # enabled: true
      # lock-name: cdc-capture:10.0.0.9:3306   # empty -> derived from the identity of the stream
      retry-interval: 5000
      lease-check-interval: 5000
      options:
        # empty -> the source MySQL; a PostgreSQL (or any other JDBC database) is named here
        # url: jdbc:postgresql://10.0.0.9:5432/cdc
        # username: cdc
        # password: cdc123
        # the lease of the leadership (the jdbc and the redis backends): it has to be clearly
        # longer than lease-check-interval, otherwise the capture refuses to start
        # lease-ms: 10000
    offset-store: jdbc
    offset-options:
      schema: cdc
      table: cdc_offset
      # the table of the terms (the fencing token), it must not be restored with the offset
      # term-table: cdc_offset_term
      auto-create: true
      # url: jdbc:postgresql://10.0.0.9:5432/cdc
      # username: cdc
      # password: cdc123
```

or on the command line — with the backend jar in the `lib/` directory and the launcher, which puts
that directory on the classpath:

```bash
cp cdc-ha-jdbc/target/cdc-ha-jdbc.jar lib/

./bin/cdc-capture \
  --cdc.capture.ha.elector=jdbc \
  --cdc.capture.offset-store=jdbc \
  --cdc.capture.offset-options.schema=cdc \
  --cdc.capture.offset-options.table=cdc_offset \
  --cdc.capture.mysql.server-id=10001 ...
```

The same job, coordinated through a PostgreSQL instead of the source MySQL — only the URL changes,
the dialect is detected from it:

```bash
cp cdc-ha-jdbc/target/cdc-ha-jdbc.jar lib/

./bin/cdc-capture \
  --cdc.capture.ha.elector=jdbc \
  --cdc.capture.ha.options.url=jdbc:postgresql://10.0.0.9:5432/cdc \
  --cdc.capture.ha.options.username=cdc \
  --cdc.capture.ha.options.password=cdc123 \
  --cdc.capture.offset-store=jdbc \
  --cdc.capture.offset-options.url=jdbc:postgresql://10.0.0.9:5432/cdc \
  --cdc.capture.offset-options.username=cdc \
  --cdc.capture.offset-options.password=cdc123 \
  --cdc.capture.mysql.server-id=10001 ...
```

The same job on ZooKeeper (the election **and** the offset), with `cdc-ha-zookeeper.jar` in the
`lib/` directory:

```bash
cp cdc-ha-zookeeper/target/cdc-ha-zookeeper.jar lib/

./bin/cdc-capture \
  --cdc.capture.ha.elector=zookeeper \
  --cdc.capture.ha.lock-name=/cdc/10.0.0.9:3306/election \
  --cdc.capture.ha.options.connect=10.0.0.9:2181 \
  --cdc.capture.offset-store=zookeeper \
  --cdc.capture.offset-options.connect=10.0.0.9:2181 \
  --cdc.capture.offset-options.path=/cdc/10.0.0.9:3306/offset \
  --cdc.capture.mysql.server-id=10001 ...
```

The same job on Redis (the lease **and** the offset), with `cdc-ha-redis.jar` in the `lib/`
directory:

```bash
cp cdc-ha-redis/target/cdc-ha-redis.jar lib/

./bin/cdc-capture \
  --cdc.capture.ha.elector=redis \
  --cdc.capture.ha.options.host=10.0.0.9 \
  --cdc.capture.ha.options.lease-ms=10000 \
  --cdc.capture.offset-store=redis \
  --cdc.capture.offset-options.host=10.0.0.9 \
  --cdc.capture.mysql.server-id=10001 ...
```

The launcher is a one-liner around `java -cp`; without it the wildcard of the classpath has to be
expanded by the shell:

```bash
java -cp "cdc-capture.jar:lib/*" com.dyrnq.cdc.capture.CaptureApp \
  --cdc.capture.ha.elector=jdbc ...
```

> A manifest `Class-Path: lib/` does **not** work: the JDK ignores the directories of a manifest
> class path, only the jars. That is why the `lib/` directory is put on the classpath by the
> launcher (`-cp "$JAR:$LIB/*"`, the wildcard is expanded by the JVM) and not by the jar itself.

**Every replica needs its own `server-id`**: MySQL kicks the older binlog dump connection out when
a second one connects with the same server-id.

**Every job needs its own lock**: the default name is derived from the identity of the stream
(`cdc-capture:<stream-id>`, the address of the source when no identity is configured), so two
different jobs that capture from the same MySQL would compete for the same lock. Set `ha.lock-name`
when a source carries more than one job.

The role of a replica is visible in `/status`:

```json
"ha": {
  "enabled": true,
  "role": "leader",
  "phase": "capturing",
  "streamId": "10.0.0.9:3306",
  "lockName": "cdc-capture:10.0.0.9:3306",
  "elector": "jdbc",
  "auto": true,
  "offsetStore": "jdbc",
  "epoch": 7,
  "storedEpoch": 7,
  "roleSince": 1767225600000,
  "lastElectionAt": 1767225600000,
  "lastElectionError": null,
  "electionAttempts": 3,
  "takeoverFailures": 0,
  "takeoverError": null
}
```

The **role** alone does not say enough: a standby that waits for the leader and a standby whose
takeover keeps failing are both a standby. The **phase** tells them apart:

| Phase         | What it means                                                                      |
| ------------- | ---------------------------------------------------------------------------------- |
| `waiting`     | the replica waits for the leader (or the takeover has not started yet)              |
| `taking-over` | the replica holds the lock and takes over: it reads the offset and connects         |
| `capturing`   | the replica captures and delivers                                                 |
| `fenced`      | the write of the offset was refused: another leader has taken over                 |

The **epoch** is the token of this process (`0` for a standby that has not taken a term yet) and
the **storedEpoch** is the token that is in the shared storage: it is the term of the leader, and
it tells a storage that holds a term from a storage that was emptied behind the back of the
capture. The **storedOffset** (at the top level of `/status`) is the position of the stream as
every replica of the job sees it, next to the **lastOffset** — the position as this process sees
it, and the **lastDeliveryAt** — the moment of the last delivery (it tells an idle capture from
a stuck one). The **roleSince**, **lastElectionAt**, **lastElectionError** and
**electionAttempts** say when the role changed, when the election was tried the last time, how
often it was tried and why it failed the last time.

The readiness follows the role: a **standby** waits for the leader, so it is ready (an
orchestrator that restarts a standby would restart it for ever). A replica whose takeover keeps
failing is not ready: it is not waiting for a leader, it is broken (see
[the probes](../README.md#the-probes-the-liveness-and-the-readiness)).

## What the HA mode guarantees (and what it does not)

- **no gap**: the new leader continues from the offset of the shared storage, no change is lost;
- **at-least-once**: the old leader may have delivered a batch that was not written into the shared
  offset yet → the new leader replays it. The duplicates are removed by the idempotent upsert of
  the sink (by primary key);
- **a duplicate window of at most `lease-check-interval`**: a leader that has lost the lock can
  still deliver for up to one lease check — keep the interval small (the default is 5s). The
  backends that tell the change of the lock themselves (the ZooKeeper one) shrink that window: the
  leader is told that it lost the lock at the moment it happens;
- **a duplicate window of at most the session timeout when the connection to the backend breaks**:
  the leader of the ZooKeeper backend keeps its leadership while its session can be alive, so it can
  deliver until the session expires (the ensemble expires it at the same moment). The offset of the
  leader that was replaced is refused by the fencing of the epoch all the same (see
  [the state of the connection to the backend](#the-state-of-the-connection-to-the-backend));
- **the batches of a term that lost the leadership are not delivered**: every leadership term gets
  its own queue, and the batches that were still waiting in it are dropped when the term ends — the
  new leader replays them from the shared offset. Without that, the new term would deliver the
  batches of the previous one and move its own offset backwards (the write would be rejected by the
  fencing of the epoch anyway);
- **a takeover that fails leaves nothing behind**: the producer, the publisher and the source that
  came up are stopped, and the queue of the term is dropped — the next takeover starts a pipeline
  of its own;
- **the sink is not involved**: the failover happens on the capture side, the MQ is the only state
  that is shared.

## The end-to-end verification

```bash
./scripts/ha-e2e.sh                                     # the named lock of MySQL and the shared table
JDBC_URL=jdbc:postgresql://127.0.0.1:5432/postgres \
  JDBC_USER=postgres JDBC_PASSWORD=postgres \
  ./scripts/ha-e2e.sh                                   # the advisory lock of PostgreSQL
OFFSET_STORE=zookeeper ELECTOR=zookeeper ./scripts/ha-e2e.sh   # the ephemeral nodes of ZooKeeper
OFFSET_STORE=redis ELECTOR=redis ./scripts/ha-e2e.sh           # the hash and the lease of Redis
```

The ZooKeeper combination can protect its nodes with the digest authentication of the ensemble:

```bash
OFFSET_STORE=zookeeper ELECTOR=zookeeper ZK_USERNAME=cdc ZK_AUTH=secret \
  ./scripts/ha-e2e.sh                                         # the nodes belong to the user of the credential
```

The script starts two replicas against the local MySQL and verifies: exactly one of them is the
leader, the leader writes its offset into the shared storage, the standby takes over after a
SIGKILL of the leader and resumes from the shared offset, the stream continues without a gap and
the role is handed over within a second after a graceful stop. The messages go into a stream of
Redis, so it needs a Redis on 127.0.0.1:6379 as well.

The combination of ZooKeeper verifies one case more: the znode of the token is deleted and created
again (an operator deletes it by mistake), and the version of its data starts over at zero. The
write of the offset was fenced by that version, so a leader that was replaced could pass the check
again and overwrite the offset of the leader that replaced it (the ABA problem). Every term has an
identity of its own now: the script deletes the znode of the token while the first leader is
frozen, lets a second leader take the term, resumes the first one and verifies that the write of
its offset is refused, that the offset of the new leader is not overwritten and that the term of
the storage does not go back.

## The cluster of the capture (three replicas, the split brain)

Two replicas are enough to show that the leadership moves. A cluster of three is where the
interesting cases live: two standbys compete for the lock, one of them is cut off from the
coordination and the third one has to take over — and a leader that does not know that it lost the
coordination (a process that is frozen, a partition that healed in one direction only) must not be
able to write into the shared offset any more.

```bash
./scripts/ha-cluster-e2e.sh
```

The script starts three replicas of the capture against the local MySQL and verifies:

| The case | What has to happen |
| --- | --- |
| the election | exactly one of the three replicas is the leader, the two others are standbys |
| the failover | a SIGKILL of the leader: one of the standbys takes over, the fencing token moves on and the new leader resumes from the shared offset |
| the replica that comes back | the replica that was killed comes back as a standby |
| the split brain | the leader is frozen (a SIGSTOP: it cannot see that it lost the coordination) and the lock of its coordination is cut: another replica takes over, the frozen leader cannot write the offset it does not own any more (the fencing token rejects the write) and it gives the leadership up when it is resumed |
| the minority | a standby that is cut off from the coordination cannot take over when the leader dies, and it comes back as a standby when the coordination is there again |
| the stream | no row is lost, the rows keep their order, and there was never more than one leader at the same time |

The coordination of the capture lives on the source MySQL, but every replica reaches it through
**proxies of its own**: the lock of a replica and its shared offset have a path each. The fault of
one of them does not touch the other one, so the coordination of one replica can be cut without
touching the stream of the data and without touching the other replicas. The server itself is never
touched, so a run does not disturb the other tests of the machine.

The split brain is the reason of the two paths: the lock of the frozen replica is cut, so that its
session on the server dies and the lock is released, while the path of its shared offset is left
alone on purpose — the frozen leader is then able to write an offset it does not own any more, and
the fencing token has to reject it. The summary of the run names the protection that kept the
cluster of one leader.

The messages go into a stream of Redis, so it needs a Redis on 127.0.0.1:6379 as well, and the
faults need docker: the toxiproxy runs in a container (the script starts one when there is none).

## The chaos test (the continuous integration)

`.github/workflows/e2e.yml` runs on every push and pull request of `main`:

| Job | What it does |
| --- | --- |
| `build` | the build and the unit tests of every module |
| `docker` | the images: they are built, the capture and the sink run in a container of their own, they are ready, their health check succeeds, they run as the unprivileged user, and a row of the source lands in the destination through them |
| `chaos` | the chaos test: ten minutes of writes, the jittered failovers, the schema changes, the kill of a member of the group of the sink and the verification of what the sink landed |
| `ha-backends` | the four backends of the HA mode (the named lock of MySQL, the advisory lock of PostgreSQL, the ephemeral nodes of ZooKeeper, the hash and the lease of Redis) |
| `ha-cluster` | the cluster of the capture: three replicas, two standbys, the takeover, the split brain and the minority |
| `sink` | the landings of the sink: the rows of the source land in a MySQL (the generic JDBC landing) and in a PostgreSQL (the specialized landing), the state of the two destinations is compared with the state of the source, and a message that cannot be decoded does not block the partition |
| `rocketmq` | the RocketMQ implementation of the message queue |
| `matrix` | the combinations of the queue, the HA mode and the landing, against the versions of MySQL that are supported: the 8.0 and the 8.4 run the whole matrix, the 9.7 and the 5.7 run the key combinations |

The `chaos` job and the `sink` job render a **markdown summary of the run** into the summary of the
job (the tab "Summary" of the run on GitHub): the verdict, the checks with their detail, the rows
of the source and of the destinations side by side and the state of the processes. It is the first
place to look when a run of the pipeline fails: the summary is rendered even when the test dies
half way, and the tail of the logs of the capture and of the sinks is folded into it. The `sink`
job also keeps the report and the logs as an artifact of the run (`sink-e2e`), so that a run can
be looked at later. The dead letter of the messages that could not be decoded is part of that
artifact.

The chaos test (`scripts/e2e-chaos.sh`) starts two replicas of the capture in the HA mode, one
sink and the two members of the group of the sink side, and then runs six things in parallel for
ten minutes:

- the **writer** inserts, updates and deletes rows every 250 ms;
- the **chaos** kills the leader (a `SIGKILL`, without any cleanup) or the standby (a `SIGTERM`)
  every 20 to 50 seconds, measures how long the takeover takes and starts the killed replica
  again;
- the **schema** adds and drops a column and an index of the table every 45 to 75 seconds;
- the **faults** make the source stop answering every 30 to 60 seconds, for eight seconds at a
  time;
- the **watchdog** starts a replica again when it died on its own (a replica that gives up on its
  own takes its share of the work with it: the standby cannot take over when the leader dies). A
  death like that is a defect of the capture, and the report says so;
- the **sink side** kills one of the two members of the group of the sink every 40 to 70 seconds
  and starts it again (see below).

At the end the final state of the source table is read and compared with the state the sink landed
(the messages of the log of the sink are replayed). The comparison is the point of the test: the
capture delivers at-least-once, so the duplicates are tolerated, but no row may be lost, no row may
survive its deletion and no value may differ. The summary is rendered into the summary of the job,
and the test fails when a row is missing, when a row survives its deletion, when a value differs,
when the capture had to block on a row it cannot decode, when no failover happened at all or when a
replica died on its own.

### The high availability of the sink

The high availability of the sink is the other half of the pipeline: the sink is horizontally
scalable, the members of the same consumer group share the work, and the group has to keep its
position when a member dies. The chaos test covers it with **two members of one consumer group**
(`cdc-chaos-e2e-sink`) that read the same stream of Redis:

- the members read a table of their own (`t_order_sink`), whose rows are written once and never
  changed: the members of a group share the work and they do not keep the order of the messages of
  one key, so a table whose rows are updated would make the comparison flaky;
- every 40 to 70 seconds one of the members is killed (a `SIGKILL`) and started again, and the two
  of them take turns;
- the entries that the dead member had read but not acknowledged are simulated by a **probe**, a
  consumer that reads the entries of the group and does not acknowledge them: they wait in the
  pending list of the group, the way the entries of a member that died wait there;
- the member that is left has to **take the entries over** (it claims them after
  `claim-min-idle-ms`), the pending list of the group has to become empty again;
- the **position of the group must not go back**: a group that goes back to a position it has
  passed reads the whole stream a second time, and the rows land twice.

At the end of the run the test checks that the pending list of the group is empty (an entry is
acknowledged when it was landed, so an empty list means that everything that was delivered was
landed), that the position of the group is the end of the stream (everything that was published was
delivered to it), and that the rows of the table of the sink side are the rows of the source. The
summary of the run counts the kills of the members and the takeovers.

## The faults of the source

A kill of a replica is not the only way a stream breaks: the network between the capture and the
source breaks too. The chaos test puts a **toxiproxy** between the capture and the source and
injects the faults into that proxy — the MySQL server itself is never touched, so the fault is a
fault of the connection and not of the server. The proxy works on the TCP level, so the capture
sees a source that stops answering, which is what a network partition, a slow link or a restart
of the source looks like.

The types of the fault rotate over the run, so that a run of ten minutes covers all of them:

| the fault | what the capture sees |
| --- | --- |
| `partition` | the proxy refuses the connections and closes the ones that are open: the binlog connection dies and the capture has to reconnect |
| `timeout` | the connection dies a few seconds after it is made: a broken connection in the middle of the stream |
| `latency` | the data is delayed: a source whose IO is slow |
| `bandwidth` | the data is slow: a link with a limit of the throughput |
| `restart` | the source itself is restarted: the binlog connection dies and the coordination with the source (the election and the shared offset) goes down with it |

The capture has to reconnect and to go on where it stopped: the rows that are written during a fault
have to be delivered all the same. The comparison of the source with the sink at the end of the run
is the proof of it — a row that was written during a fault and lost on the way would show up as a
missing row.

The election and the shared offset stay on the source itself (not on the proxy), so that a fault of
the stream does not move the leadership: the takeovers are the job of the kills of the chaos, and
the test measures them separately. The restart of the source is the exception — the coordination
lives in the source, so it goes down with it, and the replicas compete for the leadership again
when the source answers.

The faults are off with `E2E_FAULT_ENABLED=0`, and the pause between them and their length are
`E2E_FAULT_MIN_SECONDS`, `E2E_FAULT_MAX_SECONDS` and `E2E_FAULT_SECONDS`. The restart of the source
is off by default (`E2E_FAULT_RESTART=1` turns it on): the MySQL of a development machine is often
shared with other programs, and the test has no business stopping it. The continuous integration
turns it on, because the source there is a container of the job alone. The summary of the run
counts the faults of every type.

The same test runs on a local machine:

```bash
./scripts/e2e-chaos.sh                          # ten minutes
E2E_DURATION_SECONDS=120 ./scripts/e2e-chaos.sh  # a shorter run
```

It needs a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on 127.0.0.1:6379, the built
jars and python3. The faults of the source need docker: the toxiproxy runs in a container (the
script starts one when there is none). The verification itself is `scripts/e2e-report.py`: it
parses the log of the sink, compares it with the state of the source table and renders the summary.
