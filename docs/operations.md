# Semantics and operational notes

The semantics of the stream and the notes of the operation: the delivery, the poison messages, the
backpressure, the snapshot and the resumption of the offset. The overview of the project is in the
[readme](../README.md).

## Delivery semantics: at-least-once

- capture: an **idempotent producer** (`acks=all` + `enable.idempotence=true` on Kafka),
  a failed delivery is retried with an exponential backoff (500ms → 10s) and is **never dropped**;
  the offset is written to the offset storage **only after that batch has been delivered
  successfully** → a restart replays at most the last batch, nothing is lost. The same holds during
  the shutdown: when a batch cannot be delivered, the offset stays **behind** it and the batches
  that are still queued are not delivered either — the next leader replays them from the stored
  offset.
- capture: **the delivery of every record is checked** before the offset is written. The clients do
  not report the failure of a record where it happens: Kafka hands out a future with the `send()`
  (the broker is unreachable, the authorization fails, the delivery times out) and the Redis
  Streams answer with an error object in the list of the pipeline. Both are checked one by one, so
  a batch that holds a record that was not delivered fails as a whole and is retried — the offset
  never moves past a message that was not delivered.
- capture: a record that the broker **refuses for good** is not retried for ever. Some refusals
  cannot be repaired by a retry: the record is bigger than the broker accepts, the client is not
  allowed to write to the topic, the credentials are refused. **Every implementation tells them
  apart** — the Kafka one (the record that is too big, the authorization that fails, the name of
  the topic that the broker does not accept), the Redis Streams one (the credentials that are
  refused, a key of the stream that holds another type, a read only replica) and the RocketMQ one
  (the message that is too big, the topic the client is not allowed to write to) — and reports the
  record that will never be delivered: the delivery **stops**, the offset does not move past the
  batch (nothing is lost, the batch is replayed once the problem is repaired), the reason is in the
  log and in the readiness of the capture. A record that is refused for a moment (the broker is
  unreachable, the delivery times out) is still retried.
- capture: **a record has to fit into the broker**. The limit that counts is the
  `message.max.bytes` of the broker (1 MB by default), not the `max-request-size` of the producer
  (50 MB by default): a record between the two is accepted by the client and refused by the broker
  for ever. The `max-request-size` must therefore not be bigger than the `message.max.bytes` of the
  broker.
- capture: a failure of the **offset write** is not a failure of the **delivery**: the messages are
  already in the MQ, so the batch is **not sent again** — only the write is retried (with the same
  backoff). The two failures are told apart in the log, so a storage that cannot be reached is not
  mistaken for a broker that does not answer. While the write fails, the offset stays **behind** the
  batch (the batches that are still queued are not delivered either, so that the offset of a later
  batch does not move past it): the batch is replayed after a restart, which is the price of a
  delivery that cannot be recorded.
- capture: a row that **cannot be decoded** (the TABLE_MAP of its table is missing, or its schema
  does not match the binlog) is not consumed either: the offset does not move past it, the capture
  cuts the connection and reads the transaction again. The capture is blocked until the source can
  be decoded (the operator has to repair it), and its log says why.
- capture: an event of the binlog that **cannot be read** (the connector cannot deserialize it) is
  not consumed either: the capture cuts the connection and reads the transaction again from its
  beginning, so the rows of that event are read again instead of being lost. Nothing of that
  transaction is published in the meantime — **not even its commit**, which would publish the
  transaction without the rows that are missing and move the position past them.
- sink: the consumption offset is committed only after a whole batch has been landed; a failed
  landing is retried in place and **does not commit the offset**, so after a process restart
  that batch of messages is replayed.
- To get exactly-once, the persisting side has to do an idempotent upsert by primary key (Iceberg
  uses an equality-field upsert, StarRocks uses a PRIMARY_KEY table + the `__op` delete marker).

**The Redis Streams implementation builds the same semantics on the pending list of a consumer
group**: a read (`XREADGROUP`) delivers the entries and puts them into the pending list of the
group, an entry is acknowledged (`XACK`) only when the batch has been processed, so a batch that was
not processed is delivered again after a restart. The entries of a consumer that died belong to it,
so they are handed over to another consumer by a claim (`XCLAIM`) once they have been
unacknowledged for `claim-min-idle-ms` (30s by default). The claim is part of the **maintenance of
the subscription**, which the sink runs on its own timer: it does not depend on the way the topics
were subscribed, so a deployment that lists its topics explicitly (`cdc.sink.mq.topics`) hands the
messages of a consumer that died over as well. The entries that the consumer itself is processing
are never claimed: they are the ones that are being landed, and taking them would land them twice.
A consumer that is gone is dropped from the group once it holds nothing any more (the name of a
consumer holds the pid of the process that created it, so the group would grow with every
restart).

`claim-min-idle-ms` must be **larger than the time the landing of a batch takes**: when it is
smaller, the entries of a consumer that is busy are taken over by another one and the same change
is landed twice. The landing has to be idempotent in any case (the semantics are at-least-once).

A stream is a single partition, so the
changes of one row keep their order — a stronger guarantee than the per-partition order of Kafka.

**The Redis Streams have no offset**: a stream is a single partition without an offset, its position
is the id of the last entry that was acknowledged (`1700000000000-0`). The sink therefore exposes the
*positions* of the group (`/offsets` → `positions`) and not an offset — a number that looks like an
offset but is not one would send an operator looking for a position that does not exist. The
`committed` map stays empty for the Redis Streams, and `pending` holds the number of the entries
that were delivered but not acknowledged yet (`XPENDING`).

## A message that cannot be decoded (the poison messages)

A message of the queue whose body cannot be decoded (it is not JSON, the `op` is missing, or the
`op` is a type this version does not know) or whose change carries no row and no table (there is
nothing to land, so the landing would fail for ever) is broken for good: **retrying it never
succeeds**. Such a message must therefore not be retried in place — the batch would be retried for
ever, the offset would never be committed and the partition (and with it the whole sink, since the
batch is polled again) would be stuck.

The `cdc.sink.poison-policy` decides what happens to it:

| Policy | What happens |
| --- | --- |
| `skip` (the default) | the message is logged (SEVERE), counted (`counters.poisoned` of `/status`) and skipped; the rest of the batch is landed and the offset is committed, so that the partition moves on. The message is written to the dead letter (`cdc.sink.dead-letter-dir`, `./data/dead-letter` by default), one file per message, so that it is not lost |
| `block` | the batch fails and is retried in place: the partition waits for an operator. Nothing is lost, but the sink does not move on either |

The dead letter holds the topic, the key, the headers, the reason and the payload of the message
(base64 when the payload is not text), so that a message can be looked at and replayed by hand.

A message whose **content is gone** is a poison message of the same kind: the entry of the queue was
trimmed before it could be read (the trimming of the Redis Streams does not always know what a
consumer group has read), so there is nothing to land and retrying it can never succeed. It is
skipped whatever the policy is — the partition must not be stuck for ever on a message that will
never be readable — and it is written to the dead letter with the reason of the loss.

**When the dead letter cannot be written, nothing is skipped.** The dead letter is the last copy of
a change that the sink drops: it is the reason why the sink is allowed to drop it. When the write
fails (the directory is not writable, the disk is full), the change is **not** dropped: the batch
waits in place, the offset is not committed and the failure is counted
(`counters.deadLetterFailures` of `/status`). The directory that cannot be written is named in the
log. The only exception is a message whose content is gone: it cannot be landed at all, so it is
skipped and the failure of the dead letter is logged as SEVERE instead of blocking the partition.

**A landing that fails is not a poison message**: it is retried in place, because the failure may
be transient (the destination is down) and the data must not be lost. A failure that is permanent
is handled by the landing policy, see
[a change that cannot be landed](#a-change-that-cannot-be-landed).

## A change that cannot be landed

A landing that fails is not a poison message: the failure may be transient (the destination is
down, a lock is held), and the data must not be lost. The sink therefore retries the batch in
place, without committing the offset.

Some failures are **permanent** though: a value that is too long for the column, a constraint that
is broken, a column that does not exist any more, a value that cannot be converted to the type of
the column (a text in a numeric column, a date that is not a date), a DDL that the destination
does not understand (a view of MySQL in a PostgreSQL), a conflict target that the destination does
not have. They fail in the same way on every attempt, so retrying them for ever blocks the
partition — and with it the whole consumer group.

A landing that tells the two apart says so: it throws a `NonRetryableException` with the change
that cannot be landed (the JDBC landing writes the rows one by one, each of them in a savepoint,
so that it can tell the sink which row does not fit the destination). The
`cdc.sink.landing-policy` then decides what happens to it:

| Policy | What happens |
| --- | --- |
| `block` (the default) | the batch is retried in place: the partition waits for an operator. Nothing is lost, but the sink does not move on either |
| `skip` | the change is written to the dead letter (a file with `kind: record`: the operation, the table, the row and the schema of the change), the rest of the batch is landed and the offset is committed, so that the partition moves on. The change is counted (`counters.skipped` of `/status`) |

A failure that is **transient** is never skipped, whatever the policy is: the destination comes
back and the rows are not lost. A landing that does not tell the two apart (it cannot say whether
the destination is down or the row is broken) waits in place, whatever the policy is.

**The landing that does not come up.** The destination is not always there when the sink starts:
the database is restarting, the network is not ready yet, the connection times out. The sink does
**not** die for that — it retries the landing with the same backoff as a failed landing
(`cdc.sink.retry-backoff-ms`, capped at 30s) and **consumes nothing** while the destination cannot
be reached: the offset is committed only after a successful landing, so nothing is lost and
nothing is taken from the queue that cannot be landed. The state is visible: `/status` answers
`landingReady: false` and the reason in `landingError`, and the progress line repeats it. The
readiness says it too: `/ready` answers 503 while the destination cannot be reached, so the
sink does not look healthy while it lands nothing. A
**wrong configuration** is not a transient failure: an unknown type of landing, a missing option
(the `url` of the JDBC landing, the `hosts` of the Elasticsearch one) or an option that cannot be
right (a `url` that is not a JDBC URL) is refused **before the consumption starts**, and the
process stops and says what is wrong. The sink never stays up and consumes nothing: that would be
a process that looks healthy and does nothing.

## Backpressure

Inside capture there is a bounded queue: the queue is full → the binlog thread blocks → the TCP
backpressure goes back to MySQL → the binlog of the source database piles up on the server side.
**Being slow is fine, losing data is not**. If the `queue.size` in `/status` keeps approaching
`queue.capacity`, the downstream (or the MQ) cannot keep up.

## The first start: the snapshot of the source

The capture streams the **changes** of the source. It does **not** copy the rows that are already
there: the first start of a table is made of two halves, and they are not made by the same tool.

- the **snapshot**: the rows of the source as they are at a given instant. It belongs to the
  operator (or to another tool): this project reads the binlog of the source and nothing else (the
  tables are only read for the schema of a table), so it never copies the data of the source.
- the **increments**: the changes that come after the snapshot. They are what the capture publishes
  and what the sink lands.

The consequence of that boundary is that the snapshot and the position of the capture have to
**correspond to the same instant** — otherwise the destination ends up with rows that are too old
or too new.

The procedure of a first start:

1. take the snapshot **with the position of the source in it**: `mysqldump --single-transaction
   --source-data=2` (MySQL 8.0; `--master-data=2` before it) writes the binlog file and the
   position of the dump into the dump itself, and the snapshot is a consistent read view of the
   InnoDB tables — the position and the rows belong to the same instant;
2. load the snapshot into the destination (the landing is an **upsert** by the primary key, so the
   rows of the snapshot can be loaded into a destination that already holds rows);
3. start the capture at the position of the dump: `--cdc.capture.mysql.binlog-filename=<file>
   --cdc.capture.mysql.binlog-position=<position>` (or `gtid-set` in the GTID mode). The capture
   publishes the changes that come after that position, and the sink writes them over the rows of
   the snapshot.

**The order matters.** The position has to be read **at the same instant** as the snapshot, or
**before** it: a position that is read *after* the snapshot leaves a gap (the changes that
happened in between are neither in the snapshot nor in the stream, and they are lost for good). A
position that is read *before* the snapshot is safe — the stream then covers a superset of the
window, and the increments of the window are written over the rows of the snapshot (the landing is
an upsert, so the destination converges to the state of the source). The `--source-data=2` of the
dump does both at once. The position can also be read by hand (`SHOW BINARY LOG STATUS`, or
`SHOW MASTER STATUS` before MySQL 8.4), but then it is the operator who has to take the snapshot
at that instant.

**A window that was lost is loaded again with a snapshot.** When the capture stops because the
binlog of its position has been purged (see
[Offset resumption](#offset-resumption)), the increments of that window are gone for good: they
are not in the binlog of the source any more and no tool can read them. The rows of the window are
loaded **again** with a snapshot of the source (a new dump of the tables that were written in the
window), and the capture goes on:

- with `purged-binlog-policy=earliest` the capture starts at the oldest binlog file the source
  still has: the increments that are still there are replayed and written over the rows of the
  snapshot (the landing is idempotent, so the duplicates are harmless);
- with `purged-binlog-policy=latest` the capture starts at the current position of the source: the
  increments of the window are only in the snapshot, and nowhere else.

The snapshot of the recovery has to be taken **after** the decision, and the capture has to start at
the position of that snapshot — the same rule as the first start.

## Offset resumption

The offset is written **after** the batch has been delivered successfully, so a restart replays at
most the last batch (nothing is lost, a duplicate is possible — at-least-once).

**A broken binlog connection is not a restart.** The capture process stays alive and reconnects, and
it goes on **where it stopped**, not where it started: a reconnect that went back to the starting
position of the configuration would read the whole stream again and publish everything twice (and
it would fail forever if the binlog file of the start has been purged in the meantime). The
reconnect uses the position the capture has read, rounded **down to the beginning of the
transaction that was being read**:

- the transaction is read again **as a whole** — it is never cut in half, and the rows that were
  still buffered are dropped, so they are not published twice;
- when no transaction was open, the position of the last event that was read is used;
- in the GTID mode the position is the **set of the executed GTIDs** (`uuid:1-5:8,uuid2:7`), and
  the server is asked for the transactions that are not in it.

The **tagged transactions of MySQL 8.4** are part of it: a transaction that is tagged
(`SET GTID_NEXT='AUTOMATIC:tag'`) has no GTID event in the binlog but a **GTID_TAGGED** one, and
its GTID (`uuid:tag:8`) keeps its tag in the set (`uuid:1-5:8,uuid2:tag:3`). Every tag has its own
sequence numbers, so the tag is what tells the transaction 8 of a tag from the transaction 8
without one: without it the server would send the tagged transaction again after a reconnect, and
the untagged one would never be sent.

The offset store is **not** the position of a reconnect: it is older (it is only written after a
successful delivery), so resuming from it would replay the whole in-flight window for nothing. The
position the capture reads is always at or after the delivered offset, so nothing is lost.

**The capture watches the connection itself.** The keepalive of the binlog connector is **off** by
default (`cdc.capture.mysql.keep-alive`): the connector reconnects on its own when it thinks that
the connection is broken, and it does it with the **same server-id** — the source then closes the
connection of the capture ("a replica with the same server-id has connected"), and the connector
reads the stream again **from the position it started at**, publishing everything twice. Instead of
that, the capture watches the stream itself: the source sends a **heartbeat** every
`heartbeat-interval` milliseconds, even when nobody writes to the database, and the heartbeat is the
proof that the connection is alive. A source that stays silent for `silence-timeout` has a broken
connection: the capture asks the source over JDBC whether it is still there (the log then tells a
broken connection from a source that is gone) and cuts the connection. The reconnect is then the one
of the capture, and it goes on where the capture stopped. The position of the stream is **not** the
signal: a quiet source sends its heartbeats at the same position again and again.

**A refused binlog file is a suspicion, not a verdict.** MySQL says "the binlog file is not there"
with the error 1236 — but it says the same when it closes the connection of a replica because
another replica with the same server-id has connected. Nothing is purged in that case, and a
capture that stops itself loses the stream for good. The capture therefore asks the source which
binlog files it still has (`SHOW BINARY LOGS`) and stops **only** when the file of its position is
really gone. When the files cannot be read (the source does not answer), the capture goes on: a
capture that stops on a suspicion loses the stream, and the source may very well be having a bad
day.

**A restart in the GTID mode.** The `gtid-set` of the configuration is the position of the *first*
start; the position of the capture is the set of the executed GTIDs, and the offset storage carries
that set. The two are **merged** (the union): what one of them says is done, is done. So a restart
continues where the capture stopped instead of asking the server for the whole history since the
configured set — and a takeover of the HA mode resumes at the shared offset instead of ignoring it.
An operator who raises the configured set still skips what is in it (the union is the larger of the
two).

Four storages ship with the CDC:

- `offset-store=file` (the default, and the only one **in** the capture jar): the offset file is
  `{"file":"binlog.000004","position":25969,"gtid":"","eventTs":...}`, written atomically
  (temporary file + `ATOMIC_MOVE`). Its path comes from `offset-options.path` (default
  `./data/cdc-offset.json`). **This file must be on a persistent volume**, otherwise a restart
  replays everything from the beginning.
- `offset-store=jdbc` (the jar `cdc-ha-jdbc`): the offset lives in a table of a JDBC database
  (`cdc.cdc_offset`, the source MySQL by default, see
  [High availability](high-availability.md#high-availability-leader-election)). It survives the loss of the process and
  it is shared by the replicas of the same job — which is what the failover needs.
- `offset-store=zookeeper` (the jar `cdc-ha-zookeeper`): the offset lives in a znode of a ZooKeeper
  ensemble (`{"epoch":7,"file":"binlog.000004","position":25969,"gtid":"","eventTs":...}`), shared in
  the same way. The `dataVersion` of the znode is the token of the compare-and-set that fences the
  write of a leader that has been replaced.
- `offset-store=redis` (the jar `cdc-ha-redis`): the offset lives in a hash of a Redis
  (`cdc:offset:<stream-id>`, the fields `epoch` / `file` / `position` / `gtid` / `eventTs`), shared in
  the same way. The write is a compare-and-set in a Lua script: the epoch of the hash has to be the
  one of the term of the leader, otherwise the write is rejected.

Any other implementation is added through the Java SPI (see
[Extension points](extension-points.md#extension-points-java-spi)).

**A storage that cannot be read is a failure, not an empty storage.** An empty storage is the first
start of a capture; a broken offset file is a failure that an operator has to look at. The capture
does **not** fall back to the current position of the source on its own — that would skip every
increment that was written in the meantime, and the data would be lost without a trace. The policy
`cdc.capture.offset-corrupt-policy` decides instead:

- `fail` (the default): the capture refuses to start and says which storage is broken;
- `earliest`: the capture starts at the oldest binlog file of the source (`SHOW BINARY LOGS`), so
  everything is replayed — the rows that were delivered already are delivered again;
- `latest`: the capture starts at the current position of the source; the increments of the window
  are **lost**, which is why it has to be chosen explicitly.

**The policy applies to the file storage only.** The shared storages (the table of a JDBC
database, a znode, a Redis hash) hold the offset of the **whole group** of replicas, not the
offset of one process: starting them at the oldest binlog file would deliver everything again and
break the continuity of the failover (the next leader would resume at a position that is behind
the one the previous leader had reached). So a shared storage that cannot be read always fails
fast — the capture refuses to start, and in the HA mode the takeover fails and the replica stays a
standby (it tries again).

A shared storage that holds a record that cannot be **used** fails the same way: a row without a
binlog file, a position that is not a number, a payload that cannot be parsed. Such a record is
**not** read as "no offset yet" — the capture would start at the current position of the source
and skip every increment of the window without a trace. The capture refuses to start instead, and
an operator repairs the storage (copy the offset of a healthy replica over it, or delete it: the
capture then starts at the current position of the source). The broken record is never overwritten
by the capture itself: it is the evidence of what happened.

The write of the offset fails loudly as well: the storage throws (like the shared ones do), the
publisher retries the batch, and the offset does not move past a batch that is not on the disk.

**A start position that the source does not have any more is a failure, not a position.** The
source purges its binlog files (the retention of the server, a `PURGE BINARY LOGS`, a
`RESET MASTER`), and the increments that were written after the start position are then **not on
the source any more**: no tool can read them any more. The capture checks the position against the
binlog files of the source (`SHOW BINARY LOGS`) **before it starts**, and the policy
`cdc.capture.purged-binlog-policy` decides:

- `fail` (the default): the capture refuses to start and says that the binlog of the start
  position has been purged — the window has to be loaded again (a snapshot of the source) before
  the capture goes on. The process goes away with the exit code 1: a capture that is up but
  captures nothing is a lie;
- `earliest`: the capture starts at the oldest binlog file the source still has, and the increments
  of the window are **lost**;
- `latest`: the capture starts at the current position of the source, and the increments of the
  window are **lost**.

The check is done in the **file/pos mode**: in the GTID mode the position is a set of transactions
and not a file. It does not depend on the storage: the binlog of the offset of a shared storage can
be purged as well.

Without that check the failure looks like a broken connection: the connector asks for a file that
does not exist, the server refuses it, and the capture connects again — over and over again, for
ever. It never starts, never publishes, and the log holds nothing but the errors of the connector.

**The same failure at runtime stops the capture.** The binlog of the position can be purged while
the capture runs (a retention that is shorter than a downtime). The server then says that it does
not know the file any more (the errors 1236 and 1237 of MySQL). The capture does **not** reconnect
for ever: it stops, says that the binlog of the position has been purged, and the process goes
away — so that the operator sees the reason instead of a log full of the errors of the connector,
and an orchestrator sees a capture that is dead instead of a capture that waits for a source that
will never answer.

## Scaling

- capture: the stream itself **cannot be sharded** (a binlog dump is one ordered stream), but
  several capture replicas **can be deployed for availability** — they compete for the lock of the
  coordination database and exactly one of them captures (see
  [High availability](high-availability.md#high-availability-leader-election)). The `server-id` of every replica has to
  be different.
- sink: just add replicas, but **the concurrency ceiling = the number of topic partitions**. The
  partition count is fixed when capture creates the topic; to add partitions afterwards you have to
  change the topic configuration and restart capture (an already existing topic is not modified).
  On RocketMQ the ceiling is the number of **queues** of the topic, and the consumer of the sink
  consumes with one thread by default (`consume-thread-max`), because the order of the changes of a
  row depends on it. On the Redis Streams a topic is a single stream, so its ceiling is **one**
  consumer at a time: the replicas of the group share the work of the topics, but they never
  process one topic in parallel.

## Table schema guard

The column names are not in the binlog, they can only come from the JDBC metadata, so there are two
safeguards:

1. **DDL detection**: as soon as a DDL is recognised, one record with `op=4` is emitted (the raw
   DDL goes into the `cdc.ddl` header) and the schema cache of that table is invalidated;
2. **Column guard**: the columns of the TABLE_MAP event do not agree with the ones of the cache —
   the **names** when the source sends them, the **count** otherwise → reload the schema; if it
   still disagrees after the reload → the rows of the position **cannot be decoded**: they are not
   consumed, the capture cuts the connection and reads the transaction again, and the event is
   counted into `schema.mismatch` (misaligned data is never emitted).

A row that cannot be decoded is **never consumed**: the offset does not move past it, so it is
read again as soon as the source can be decoded. The capture is blocked until then (it cuts the
connection and connects again), and it says so in its log.

The count alone is not enough: a source that dropped a column and added another one has the same
number of columns as before, and the rows would be decoded against the wrong columns (the values
of a column would land in another one). That is why the names are compared as well, when the
source sends them.

### The schema of a position that lies before a DDL

The JDBC metadata only knows the schema of a table *now*. A capture that resumes at a position that
lies **before** a DDL (a DDL ran while the capture was not reading) reads the events of the old
shape, while the source already has the new one: the two do not fit, and the schema guard would
block the capture on the rows of that window.

The binlog knows the columns of its own position: with `binlog_row_metadata=FULL` the TABLE_MAP
event carries the names, the signedness, the nullability and the primary key of that position.
The capture rebuilds the schema of the position from them, so the rows of that window are decoded
and published instead of blocking the capture. The **types** of the columns the source still knows come
from the JDBC (the binlog carries the type of a column, but not its declaration); a column that
the source **dropped** after the position has no type in the JDBC any more, and the binlog carries
its own (the type, the size, the precision and the scale, the fractional seconds, the candidate
values of an enum and the charset). The rebuild therefore covers both directions:

- the source is **ahead** of the position (a column was added after it): the types come from the
  JDBC, the names and the order from the binlog;
- the source is **behind** the position (a column was dropped after it): the type of the column
  that is gone comes from the binlog.

**The source has to send the metadata**: `binlog_row_metadata=FULL` (the default of MySQL is
`MINIMAL`). Without it the schema of a past position cannot be rebuilt, and the capture blocks on
the rows between a DDL and the resume: they are not lost (the offset does not move past them), but
they are not published either, until the source sends the metadata.

> The setting is a global variable of MySQL and it applies to the sessions that are connected as
> well: `SET GLOBAL binlog_row_metadata='FULL'` is enough, and it needs no restart. It does not
> survive one, though: a source that is restarted goes back to the default (`MINIMAL`), and the
> events it writes after the restart carry no column names any more. Use
> `SET PERSIST binlog_row_metadata='FULL'` (or the `my.cnf` of the server) when the source is
> restarted — otherwise the capture blocks on the rows of the window between a DDL and the resume.
> The capture says so in its log:
>
> ```
> SEVERE: the rows of demo.t_order cannot be decoded, the capture is blocked and the connection is cut:
>         the table schema does not match the binlog: binlogColumnCount=5 jdbcColumnCount=6
>         reason=the source does not send the column names of the position
>                 (binlog_row_metadata=FULL is needed to rebuild the schema of a position)
> ```

### The row image of the source

The source has to send the **whole row**: with `binlog_row_image=MINIMAL` (the default of MySQL) the
row of an UPDATE only carries the columns that changed, and the value of a column that is not in
the image of a row is **not known** — it is not NULL.

The landing writes the row as it is (an upsert of the whole row), so the columns that are not in
the image would be written as NULL: the values of the destination would be destroyed, and nothing
in the pipeline would say so. The capture therefore **does not publish such a row**: it blocks on
it (the offset does not move past it, the transaction is read again) and it says so in its log:

```
SEVERE: the rows of demo.t_order cannot be decoded, the capture is blocked and the connection is cut:
        the source does not send the whole row (binlog_row_image is not FULL): the column(s) amount, qty
        are not in the image of the row, their value is not known (the source has to run with binlog_row_image=FULL)
```

The capture also **does not start** with a source that does not send the whole row: the mode is
read from the source when the capture starts, and the process goes away with a clear message
instead of publishing rows that destroy the values of the destination.

> The setting is a global variable of MySQL and it applies to the sessions that are connected as
> well: `SET GLOBAL binlog_row_image='FULL'` is enough, and it needs no restart. It does not
> survive one, though: use `SET PERSIST binlog_row_image='FULL'` (or the `my.cnf` of the server)
> when the source is restarted — otherwise the capture does not start any more.

### The transactions of the source

The source that runs with `binlog_transaction_compression=ON` (MySQL 8.0.20 and newer) writes a whole
transaction as **one event** of the binlog (the type 40), and the rows of the transaction are
inside it. The capture cannot decode them, so it **does not start**: the mode is read from the
source when the capture starts, and the process goes away with a clear message instead of
publishing nothing while the position moves past the transactions it cannot read.

If the option is turned on while the capture runs, the capture is blocked on that transaction (the
offset does not move past it, the transaction is read again) and it says so in its log:

```
SEVERE: a compressed transaction cannot be read, the capture is blocked and the connection is cut:
        the transaction is compressed (the source runs with binlog_transaction_compression=ON),
        the capture cannot read it. Set binlog_transaction_compression=OFF on the source (it needs no restart)
```

> The setting is a global variable of MySQL: `SET GLOBAL binlog_transaction_compression=OFF` is
> enough, and it needs no restart. The option is off by default.

### The XA transactions of the source

An **XA transaction** is spread over the binlog: the rows are written by its branch (`XA START` …
`XA END`) and the transaction itself is committed (or rolled back) by a later statement (`XA COMMIT
` / `XA ROLLBACK`). The capture reads it as one transaction, with a buffer of its own for every
identifier (`XID`):

- the rows of a transaction are published when it is **committed** — the commit publishes them in a
  batch of their own, never mixed with the rows of another transaction;
- the rows of a transaction that is **rolled back** are dropped: they never reach the downstream, the
  target does not end up with rows the source does not have;
- the `XA PREPARE` publishes nothing: the transaction is not committed yet.

The rows of a transaction that is prepared but not committed yet are still in the binlog of the
source, so the position does not move past it: after a reconnect the transaction is read again
and the rows are published when its commit arrives.

## The logs

Both applications log with `java.util.logging` (the default level is `INFO`). The lines an
operator needs:

| Line                                                       | What it tells                                                                                                       |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `capture started: … serverId=… mq=… offsetStore=… start offset=… filter=…` | the capture is up: the source, the server-id, the queue, the offset it starts from and **the filter** (a capture that reads nothing looks exactly like a capture that has nothing to read) |
| `the Kafka producer is created: brokers=…` (and the Redis / RocketMQ ones) | **which broker** the process talks to — the first thing to check when nothing arrives                                 |
| `sink started: mq=… group=… sink=… poisonPolicy=… subscribed=…`             | the consumer group, the landing and the subscription                                                                  |
| `sink progress: polled=… handled=… batches=… commits=… failures=…`          | the progress of the sink, every `cdc.sink.progress-log-interval-ms` (60s by default, `0` switches it off); it is written even when nothing happens, so an idle sink and a stuck sink can be told apart |
| `publisher progress: published=… failures=… queued=…/… lastOffset=…`        | the progress of the capture; **the size of the queue is the distance between the binlog thread and the broker** — a queue that grows means that the broker is slower than the source |
| `Landing failed (retry #N) topic=… messages=… elapsed=…ms: …`                | a landing that fails: the topic, the size of the batch and how long it has been failing; the **first** failure carries the stack trace, the retries only the message |
| `Failed to deliver to the MQ (attempt #N), retrying in …ms: records=… topics=…` | a delivery that fails: the attempt, the backoff, the number of the records and their topics; the first failure carries the stack trace |
| `The delivery stops: a message will never be delivered: …`     | a record that the broker refuses for good (it is too big, the client is not allowed to write to the topic): the delivery stops instead of retrying the batch for ever, the offset does not move past the batch (nothing is lost) and the reason names the topic and the key of the record |
| `Failed to save the offset (attempt #N), retrying in …ms: the batch is delivered, it is not delivered again: …` | a **failure of the offset write** — the batch is already in the MQ, so it is not sent again, only the write is retried; the problem is the storage, not the broker |
| `binlog communication failed at <file>:<pos>: …`                              | a broken binlog connection and **the position it was at** — where the capture stopped                                                |
| `starting in file/pos mode: <file>:<pos>` (or `starting in GTID mode: <set>`)  | the position a connection starts from — after a reconnection it is **the position the capture stopped at**, not the position of the configuration |
| `the rows of … cannot be decoded, the capture is blocked and the connection is cut: … reason=…` | a row that could not be decoded safely: the **reason** says why (the source does not send the column names of the position, the source does not send the whole row, or the schema of the table cannot be read). The row is **not lost** — the offset does not move past it, the transaction is read again — and the counters `schema.mismatch` / `schema.blocked` of `/status` count it |
| `an event of the binlog cannot be read, the capture is blocked and the connection is cut: …`   | an event that the connector could not deserialize: the capture cuts the connection and reads the transaction again from its beginning, so **no row is lost**. The most common cause is a start position in the middle of a transaction: the TABLE_MAP of the table is missing then |
| `the schema of the position is rebuilt: … columnCount=…` | the capture resumed at a position that lies before a DDL and rebuilt the schema of that position out of the binlog: the rows of that window are published instead of being dropped |
| `capture stopped: published=… publishFailures=… enqueued=…` / `sink stopped: polled=… handled=… commits=… failures=…` | the final counters of the process                                     |
| `[SINK] topic=… op=… db=… table=… key=… ts=… row={…}`                        | the changes themselves (the `log` landing)                                                                              |

The lines of the `log` landing are the ones the end-to-end test parses; the progress lines never
carry the `[SINK] ` marker, so they are not mistaken for a change.

**The last lines of the process.** The JDK closes the handlers of `java.util.logging` when the JVM
shuts down (the hook `Logging-Cleaner` of the `LogManager` resets the configuration), and it does
it *in parallel* with the shutdown of the application: without a precaution the counters of the
shutdown would be formatted and then dropped, without any error in the log. The applications put a
console handler back before they write them, so `capture stopped: …` and `sink stopped: …` really
reach the operator.

**The encoding of the log.** The log is UTF-8, whatever the locale of the host is. The handler of
the console writes to `System.err`, and the charset of that stream (`stderr.encoding`) follows the
locale: on a host whose locale is not a UTF-8 one (the `C` locale of a container, for instance),
every character that is not ASCII would be written as `?` — the text of a row would be lost in the
log of the `log` landing, which the end-to-end test parses.
