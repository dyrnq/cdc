# Development

The build of the project, the formatting, the matrix of the end-to-end test and the packaging. The
overview of the project is in the [readme](../README.md).

The project ships a Maven Wrapper, so a local Maven installation is not required:

```bash
./mvnw clean install          # full build + unit tests
./mvnw -pl cdc-mysql test     # run a single module only
```

`./mvnw` downloads Maven 3.9.9 on the first run and verifies it against the SHA-256 recorded in
`.mvn/wrapper/maven-wrapper.properties`. The distribution is fetched from a mirror; override the
location with `MVNW_REPOURL=https://your.mirror/maven` if your network requires another one.

## Code formatting (Spotless)

The code style is enforced by [Spotless](https://github.com/diffplug/spotless): `spotless:check`
runs in the `validate` phase of every build, so a build fails when the sources drift from the
style. Java is formatted with `palantir-java-format` (120 columns), the POMs with `sortPom`.

```bash
./mvnw spotless:apply          # reformat the sources in place
./mvnw spotless:check          # verify only, fails on a violation
```

`palantir-java-format` needs the `jdk.compiler` internals, which are not exported by default on
JDK 16+. The required `--add-exports` flags live in `.mvn/jvm.config`, which both `mvn` and
`./mvnw` pick up.

Test coverage: the decoding of the compact row arrays, the value conversion, the DDL recognition and
the schema cache of `cdc-mysql`; the byte-level JSON compatibility of `cdc-mq`; the topic naming of
`cdc-model`; the options of the SPI of `cdc-spi`; the leader election, the shared offset storage,
the fencing, the rules that decide whether the HA mode is on and the discovery of the SPI
implementations of `cdc-capture`; the detection of the dialect, the election, the shared offset
storage and the fencing of `cdc-ha-jdbc` (against MySQL **and** PostgreSQL); the options, the paths,
the election and the compare-and-set of the offset storage of `cdc-ha-zookeeper`; the options, the
lease and the compare-and-set of the offset storage of `cdc-ha-redis`; the closed loop of the
Redis Streams of `cdc-mq-redis`; the options of the Kafka and the RocketMQ implementations of
`cdc-mq-kafka` and `cdc-mq-rocketmq` (the naming of the topics of RocketMQ included); the schema
of the table and the codec of its header of `cdc-model` and `cdc-mq`; the options, the mapping of
the types, the evolution of the schema and the plans of the writes of `cdc-sink-jdbc`; the types
and the translation of the DDL of `cdc-sink-postgresql`; the documents, the bulk request and the
mapping of `cdc-sink-es`.

The end-to-end verification of the HA mode (two replicas, a failover, the continuity of the
stream) is a script:

```bash
./scripts/ha-e2e.sh                                     # the named lock of MySQL and the shared table
JDBC_URL=jdbc:postgresql://127.0.0.1:5432/postgres \
  JDBC_USER=postgres JDBC_PASSWORD=postgres \
  ./scripts/ha-e2e.sh                                   # the advisory lock of PostgreSQL
OFFSET_STORE=zookeeper ELECTOR=zookeeper ./scripts/ha-e2e.sh   # the ephemeral nodes of ZooKeeper
OFFSET_STORE=redis ELECTOR=redis ./scripts/ha-e2e.sh           # the hash and the lease of Redis
```

The ZooKeeper combination also runs with the digest authentication (`ZK_USERNAME` and `ZK_AUTH`),
which protects the nodes of the backend with the ACL of the user of the credential.

The end-to-end verification of the **cluster** of the capture (three replicas, two standbys, the
takeover, the split brain and the minority) is a script too:

```bash
./scripts/ha-cluster-e2e.sh     # the faults of the coordination need docker (the toxiproxy)
```

The end-to-end verification of the **RocketMQ** implementation of the message queue (the rows
arrive, the order of the changes of a row survives the round trip, the headers survive, the sink
commits its offsets on the broker, the topics of the tables whose name holds the separator or a
character the broker does not accept are escaped on the broker and every table of the source has a
topic of its own) is a script too:

```bash
./scripts/rocketmq-e2e.sh             # a RocketMQ of its own is started with docker and stopped at the end
ROCKETMQ_MANAGE=0 ./scripts/rocketmq-e2e.sh   # the RocketMQ that already runs at 127.0.0.1:9876
```

When a RocketMQ already listens on the port of the name server, the script cannot publish its own:
set `RMQ_NAMESRV_PORT` / `RMQ_BROKER_PORT` to free ports, or use `ROCKETMQ_MANAGE=0` to run against
the one that is already there.

The end-to-end verification of the **landings** (the rows of the source land in a MySQL and in a
PostgreSQL, the table of the destination is built out of the schema of the source, an update lands
as an upsert, a delete removes the row, a table without a primary key lands in the technical key
column, a column that is added in the source is added in the destinations, a message that cannot be
decoded does not block the partition) is a script too:

```bash
./scripts/sink-e2e.sh
```

It needs a running MySQL on 127.0.0.1:3306 (root/root), a running PostgreSQL on
127.0.0.1:5432 (postgres/postgres), a running Redis on 127.0.0.1:6379, the built jars and the
mysql and the psql clients.

The script publishes a message that cannot be decoded into the stream of the table (its body is
not a change of the protocol) and checks that the sinks skip it, count it, write it to the dead
letter and land the messages behind it all the same. `POISON_POLICY=block ./scripts/sink-e2e.sh`
runs the sinks with the blocking policy instead: the partition waits for an operator then, so the
messages behind the poison message do not land and the run fails (that is what the check is
there for).

The run renders a **markdown summary** into `/tmp/cdc-sink-e2e/report.md`: the verdict, the
checks with their detail, the rows of the source and of the two destinations side by side and the
state of the three processes. When the CI runs it, the summary is appended to the summary of the
job, so that the result of the run is visible without digging into the logs. The rendering itself
is `scripts/sink-e2e-report.py`.

The end-to-end verification of the **refusal of Kafka** (the broker refuses a message for good,
the capture stops the delivery and answers "not ready", the position does not pass the batch that
was not delivered, and the sink stops as well) is a script too:

```bash
./scripts/kafka-refusal-e2e.sh     # a Kafka of its own is started with docker and stopped at the end
```

The broker of the test accepts the messages that are small enough and refuses the ones that are
too big (`message.max.bytes` is smaller than the row of the test), so the refusal is a **permanent
one**: the capture stops the publisher instead of retrying for ever, the log says that the message
will never be delivered, and `/ready` answers 503 with that reason. A broker that is **not there**
is a different behaviour — a transient failure, which is retried — and the script checks that the
two are not confused.

The end-to-end verification of the **purged binlog** (the source purges the binlog file of the
start position of the capture) is a script too:

```bash
./scripts/purged-binlog-e2e.sh    # a MySQL of its own is started with docker and stopped at the end
```

The script purges the binlog of the window of the capture and checks the three policies of
`cdc.capture.purged-binlog-policy` one by one: `fail` (the default) makes the capture stop with
the reason that the start position is not on the source any more and publishes nothing at all —
it never falls back to the current position of the source on its own; `earliest` starts the
capture at the oldest binlog file of the source and `latest` at its current position, and the
rows of the lost window are gone in the two cases. The script checks the **takeover** as well:
the leader is killed, the standby refuses to take over when the policy is `fail`, and it starts
at the oldest binlog file of the source when the policy is `earliest`.

The end-to-end verification of the **corrupted offset** (the storage of the offset holds a record
that cannot be used) is a script too:

```bash
./scripts/offset-corrupt-e2e.sh    # a MySQL and a ZooKeeper of their own are started with docker
```

The script writes a broken offset in the three shared storages (the table of a JDBC database, the
hash of a Redis, the znode of a ZooKeeper) and in the file of the capture — an illegal position, a
value that cannot be parsed, an empty value — and checks that the capture **refuses to start** and
says that the storage is broken. It checks that the capture never falls back to the current position
of the source on its own: nothing is published for the rows of the window. It checks that the
policy does not apply to the shared storages (they hold the offset of the whole group, so they
always fail fast, whatever the policy says) and that the file storage honours the three policies
(`fail`, `earliest`, `latest`), the default being `fail`.

The same script checks the **crash of the capture** that writes its offset in a file. The file of
the offset is written atomically — the content goes to a temporary file, it is put on the disk, and
it is renamed over the file of the offset — so a kill leaves the old offset or the new one on the
disk, and never a file that holds nothing. The capture that is started again resumes from the
offset that is on the disk: the rows that were written while it was down are captured, and the
batch that was delivered before the crash is not delivered again. The durability of the write is
checked with the trace of the syscalls of the capture (`strace`): the content of the temporary file
has to be on the disk before the file is renamed, and the directory has to be on the disk after the
rename. A kill does not lose the page cache of the machine, so the trace of the syscalls is the
only thing that can show it.

The end-to-end verification of the **big transaction and the big rows** (a transaction that is
bigger than the limit of the capture, and a batch of rows that is bigger than the heap of the sink)
is a script too:

```bash
./scripts/large-transaction-e2e.sh    # a MySQL of its own is started with docker
```

The script writes a transaction that is bigger than `cdc.capture.mysql.max-transaction-bytes` and
checks that the capture refuses it (it says so in its log, it publishes nothing, it does not die
with an `OutOfMemoryError`), that the stored offset stays **before** that transaction, and that the
capture reads the transaction again by itself once the limit is raised — the rows are published and
the offset moves past the transaction. It checks the landing as well: a batch of 200 rows of 64 KiB
lands in PostgreSQL with the COPY and with the COPY turned off, the two destinations hold the same
rows, the sink does not die with a heap of 64 MiB, and the fast path does not build the whole batch
in memory (the reader of the COPY is checked: it renders the rows one at a time, so the landing
holds one row and not the whole batch).

The end-to-end verification of the **type matrix** (a JSON document, an ENUM, a SET, a BLOB and a
BIT) is a script too:

```bash
./scripts/types-e2e.sh     # an Elasticsearch of its own is started with docker when there is none
```

The script writes a row whose JSON column holds a document, whose ENUM and SET hold labels with
spaces around them, whose BLOB holds **all the 256 byte values** and whose BIT holds a byte, and it
checks that the capture publishes them without a loss: the JSON document and the binary values are
carried as base64, the ENUM as its label and the SET as the comma separated labels, the spaces
included. The **partial update** of a JSON column is covered as well: the source runs with
`binlog_row_value_options=PARTIAL_JSON`, so the binlog carries the difference of the document and
the capture has to publish the whole document (the difference applied to the image before the
change). The two landings are checked too: the JDBC landing holds the same document and the same
bytes, and the Elasticsearch landing holds the document as an object and the other values with the
mapping that the types of the source ask for (`object`, `keyword` and `binary`).

The end-to-end verification of the **filtering** (the databases and the tables that the capture
publishes, and the ones that it lets go) is a script too:

```bash
./scripts/filter-e2e.sh
```

The script builds three databases with two tables each and runs the capture once per
configuration — `include-databases`, `include-tables`, `exclude-databases` and `exclude-tables` —
and it checks that the objects of the configuration are the only ones that are published: the
rows of an excluded table produce **no message at all** (the stream of the table does not even
exist in the queue) and they do not land in the destination. The tables of one database that
change in the same transaction are all published. The **DDL** goes through the filters as well: a
DDL of a database (`CREATE DATABASE`) is filtered by the database only, a DDL of a table
(`CREATE TABLE`, `CREATE INDEX`) by the database and by the table, and the database of a
statement that does not name one is the database of the session. The last check is the
**position**: the changes that are filtered do not hold the position back, the change that comes
after them is published all the same.

The end-to-end verification of the **time types and of the time zones** (a TIMESTAMP, a DATETIME,
a DATE and a TIME, with the microseconds and with the zero values) is a script too:

```bash
./scripts/time-types-e2e.sh
```

The script writes the rows in a session whose time zone is not UTC and it checks that the capture
publishes the same instant the source stored: a DATETIME is a wall clock and it is not shifted, a
TIMESTAMP is converted to UTC. The same instant is written under two different time zones and the
two published values have to be identical — the capture does not depend on the time zone of the
session that wrote the row. The microseconds are not rounded and the zero values are not rewritten
(a zero value is neither a null nor the midnight of the next day). The two landings are checked as
well, and the PostgreSQL landing applies the DDL of the source: the `ON UPDATE CURRENT_TIMESTAMP`
of MySQL has no counterpart in PostgreSQL, so the translation drops the clause and keeps the
default.

The end-to-end verification of the **XA transactions and of the tagged GTIDs** (the rows of a
transaction that is prepared are published when it is committed and not before, the rows of a
transaction that is rolled back never reach the downstream, the rows of two transactions are not
mixed, and the GTID of a tagged transaction is in the set of the executed ones) is a script too:

```bash
./scripts/xa-e2e.sh    # a MySQL of its own is started with docker
```

The script starts a MySQL of the 9.7 with the GTID mode turned on: the tagged GTID
(`SET GTID_NEXT='AUTOMATIC:tag'`) is a feature of MySQL 8.4 and later, and the XA transactions are
read in the GTID mode — the mode is the one that tells whether a transaction is executed or not.
It writes an XA transaction that is rolled back, one that is committed and two that are prepared at
the same time, and it checks that the rows of a prepared transaction are published only when it is
committed, that the rows of a rolled back transaction never reach the downstream and that the rows
of the two transactions are published in the order of the commits (they are not mixed in a batch
of their own). It writes a tagged transaction as well and it checks that the tag is in the set of
the executed GTIDs of the offset: the capture is killed, it starts again with that set, and it
publishes nothing a second time.

The end-to-end verification of the **trimming of the Redis Streams** (the cap of the length of a
stream is honored only when every consumer group has read the entries, an entry that was
delivered but not acknowledged is kept, and a group that is created while the trimming runs does
not lose the entries that it has to read) is a script too:

```bash
./scripts/redis-trim-e2e.sh    # a MySQL and a Redis that are already running
```

The script starts a capture with a small `maxlen` and it writes a table per scenario. A stream
that **no consumer group** has read is not trimmed at all, a group that reads from the first entry
keeps the entries that it has not read yet, an entry that was delivered but not acknowledged stays
in the stream, and the cap of the length is honored as soon as every group has consumed
everything. The last phase injects the **race between the trimming and the creation of a consumer
group**: the groups are created and destroyed over and over again while the capture writes, and
every group that is created has to read every entry that the stream held when it was created — the
difference between the two numbers is the one that the race is judged on. A stream that is trimmed
while a group is waiting for its entries takes the messages of that group away, and they are
gone.

The end-to-end verification of the **identifiers of the documents and of the mapping of the
indices** of the Elasticsearch landing (two rows without a key are two documents, two tables
whose names are the same once they are normalized are two indices, and the mapping of an index
follows the source) is a script too:

```bash
./scripts/es-index-e2e.sh    # a MySQL and a Redis that are already running
```

The capture builds no key (`key-strategy=NONE`), so the identifier of a document is the digest of
the content of the row. The script writes two rows whose columns give the **same text** when they
are joined with a `=` and a newline, and it checks that the index holds the two rows: the digest
has to encode the content in a way that tells the two rows apart, or the second row overwrites
the first one. It writes the tables `my order` and `my_order` of the same database, and the
tables `t_order` of two databases whose names are the same once they are normalized (`es idx` and
`es_idx`): the name of an index is put in lower case and the characters that the cluster does
not accept are replaced by an underscore, so the four tables want the same two names, and the
index of each of them has to carry the identity of its table. The last phase gives a column to a
table while the landing runs: the mapping of the index has to follow the source (the new column
is a scaled float whose scaling factor is the scale of the column), and a value that the field
of the index cannot carry has to be **refused** — the cluster would round it, and the digits that
are lost are lost for good.

The end-to-end verification of the **fold key and of the order of the JDBC landing** (two rows
whose key holds the separator of the fold are two rows, and a change that refers to a row of
another table is written after the row it refers to) is a script too:

```bash
./scripts/jdbc-fold-order-e2e.sh    # a MySQL and a Redis that are already running
```

The landing folds the changes of one row of a batch: only the last one of them is written, the
ones before it are overwritten by it anyway. The row was identified by the values of the conflict
target, joined with a NUL and without any escape: the rows (`"x\0y"`, `"z"`) and (`"x"`,
`"y\0z"`) gave the same key, so the second one overwrote the first one and it was lost without a
trace. The script writes those two rows and it checks that the destination holds the two of them.

The landing used to group the records of a batch by the table of the destination before it wrote
them, so the order of the binlog was lost as soon as a transaction touched several tables: a
legal transaction (a delete of a child, an insert of a parent and an insert of a child that refers
to it) was written as the insert of the child before the insert of the parent, and the destination
refused it with a foreign key that was broken. The script writes such a transaction and it checks
that the destination holds the child and that the sink skipped nothing.

The end-to-end verification of the **semantics of the DDL** (the escapes of the candidate values of
an ENUM and of a SET, the statements that name no table, and the renames of the tables) is a
script too:

```bash
./scripts/ddl-e2e.sh    # a MySQL and a Redis that are already running
```

The candidate values of an ENUM and of a SET are read from the `COLUMN_TYPE` of the metadata of
the source, where MySQL writes the control characters of a candidate as the escapes of a string
literal: the escapes were read as a backslash and the character that follows it, so a candidate
that held a newline became `line1nline2` instead of `line1<LF>line2`, and the value that was
published and the value that was landed were not the value of the source. The script writes the
rows and it checks that the queue and the destination hold the bytes of the source.

A statement that names no table (a `CREATE USER`, a `CREATE VIEW`, a `CREATE TRIGGER`, a `CREATE
FUNCTION`, a `CREATE PROCEDURE`, a `CREATE EVENT`) does not change the structure of a table: such
a statement is not published any more, and the sink does not apply it either — the capture and the
sink can be of different versions. The script writes those statements and it checks that the queue
holds no DDL of the database and that the destination holds no object of the source. It publishes
the message of a `CREATE USER` by hand, the way an older capture publishes it, and it checks that
the sink does not create the user of the destination.

A `RENAME TABLE` may name several tables at a time (`RENAME TABLE a TO b, c TO d`): every name of
the statement is rewritten in the destination now, with the mapping of the destination, and the
schema cache of every table of the rename is invalidated — the old names and the new ones. The
script renames two tables at a time and it checks that the rows of the renamed tables travel with
the tables. It then gives the name of a table to another one: the schema cache of that name may
hold the schema of the table that had the name before, and the rows of the new table would then be
decoded against the columns of the old one, so the values would be silently misaligned. The
script checks that the row that is written after the rename holds the columns of the table that
took the name.

The rows of a table travel on the topic of its name, and the rename of a table is published on the
topic of its **old** name: the sink reads the two topics in any order, so the table of the new name
may be in the destination when the rename is read. The rename failed then — the table of the new
name was there already — and the failure was read as "the DDL was applied already", so the rename
was not applied and the destination held two tables where the source holds one. The tables of the
destination are reconciled now: the rows of the old table are copied into the table of the new name
(the rows of the new name are the newer ones, they win when the two tables have a row with the same
key) and the table of the old name is dropped. The script publishes the row of the new name before
the rename is executed, and it checks that the destination holds one table with the rows of the two
names.

The last phase asks the schema of several tables at the same time, from many threads at once: the
connection of the metadata is shared by the binlog thread and by the threads of the management
endpoints, and a connection that is used by two threads at the same time mixes the two statements
up, so the answer of an endpoint could hold the columns of another table.

The continuous integration (`.github/workflows/e2e.yml`) runs the build, the unit tests, the
chaos test, the four backends of the HA mode, the landings of the sink, the RocketMQ
implementation of the message queue, the refusal of Kafka, the purged binlog, the corrupted offset,
the big transaction, the type matrix, the filtering, the time types, the XA transactions, the
trimming of the Redis Streams, the indices of Elasticsearch, the fold key of the JDBC landing and
the semantics of the DDL on every push and pull request of `main`.

## The matrix of the combinations

The product has three axes that can be combined with each other:

| axis | the levels |
| --- | --- |
| the message queue | `redis`, `kafka`, `rocketmq` |
| the HA mode | `none`, `jdbc`, `zookeeper`, `redis` |
| the landing of the sink | `log`, `jdbc` (MySQL), `postgresql`, `es` |

Every combination of them is a cell of the matrix, and every cell is verified the same way: the
rows of the source land in the destination (row by row, the values byte for byte), and the HA mode
hands the stream over to the other replica when the leader is killed (the fencing token moves on
and the new leader resumes from the shared offset).

The schema of the table of the source changes in every cell as well: a column is added, an index
is created on it, and the index and the column are dropped again. The landing that has a
destination applies the DDL of the source to it, so the destination follows every step of the
evolution and ends up with the schema of the source (the column and the index are gone).

The capture reads the binlog of MySQL in one of two modes: the file/pos mode (the position is the
name of the binlog file and the position in it) or the GTID mode (the position is the set of the
transactions that the server has executed). The mode is not an axis of the matrix: the last
component of the name of a cell says which mode it runs in (`mq/ha/sink/gtid`). The cells of the
GTID mode are in every tier: they kill the leader and they kill the capture itself, and they
check that the new leader and the capture that starts again read the offset storage back (the set
of the storage is merged into the set of the configuration), that they resume after the
transactions of the storage and that no row is lost and none is published twice.

The shared offset is in a backend of its own in every one of those cells: the JDBC one, the
ZooKeeper one and the Redis one. A backend that keeps the set of the transactions in its own way
(the JSON of a znode, the fields of a hash) has to give it back the same way, and the cells of
the GTID mode are what proves it.

```bash
MATRIX_TIER=smoke ./scripts/matrix-e2e.sh                  # the key combinations
MATRIX_TIER=pr MATRIX_PARALLEL=4 ./scripts/matrix-e2e.sh   # the pairwise array of the combinations
MATRIX_TIER=full MATRIX_PARALLEL=4 ./scripts/matrix-e2e.sh  # the whole matrix
MATRIX_TIER=gtid ./scripts/matrix-e2e.sh                   # the cells of the GTID mode only
MATRIX_CELLS=redis/jdbc/jdbc ./scripts/matrix-e2e.sh        # these combinations only
```

The cells are isolated from each other: every cell has a database of the source of its own (the
capture includes only that one), a table of the shared offset of its own, a lock of its own, its own
keys of the Redis, its own path of ZooKeeper, its own consumer group, its own destination and its
own ports. The cells can therefore run at the same time (`MATRIX_PARALLEL`).

The ports of a cell are the ones of the base of the run (`8200` and `8400`) when they are free, and
the ones of the kernel otherwise. A machine whose range of the ephemeral ports is wide
(`1024-65535`) can hand such a port to an outgoing connection of another process before the cell
binds it: the cell asks for another port and starts again. The connections of the cell itself
cannot take the port it wants: the applications bind their port before they connect to anything.

The script needs a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on
127.0.0.1:6379, a running PostgreSQL on 127.0.0.1:5432 for the cells that land in it, a running
ZooKeeper on 127.0.0.1:2181 for the cells that use it, the built jars and the mysql and the psql
clients. The Kafka, the RocketMQ and the Elasticsearch are started with docker when they are not
there yet (and stopped at the end of the run). The Kafka and the RocketMQ of a run are its own:
they listen on their own ports and they are thrown away at the end of it, because a broker that is
kept from one run to the next holds the topics of the cells that ran before, and the consumer group
of a cell would then start where it stopped the last time. The cells of the GTID mode need a source
that has the GTID mode of MySQL turned on: the script starts a MySQL of its own for them with docker
(`127.0.0.1:3307`, `--gtid-mode=ON --enforce-gtid-consistency=ON`) and stops it at the end of the
run.

The run renders a **markdown summary** into `/tmp/cdc-matrix-e2e/report.md`: the matrix itself
(one table per landing, the queue on the rows and the HA mode on the columns), the cells of the
GTID mode, the cells that were put under a fault and the summary of the run. When the CI runs it,
the summary is appended to the summary of the job. The rendering itself is
`scripts/matrix-e2e-report.py`, and the cells are driven by `scripts/matrix-e2e.sh` (the adapters
of the axes are in `scripts/lib/matrix-*.sh`).

The continuous integration runs the pairwise array on every pull request and the whole matrix
every night.

## The version of MySQL

The version of MySQL is a property of the **run** and not an axis of the matrix: every cell of a
run reads the same source, so the cells are the same whatever the version is. The image of the
source is given with `MATRIX_MYSQL_IMAGE`, and the driver starts a MySQL of that image (the source
of the run is then that one, and the cells of the GTID mode read a MySQL of the same version):

```bash
MATRIX_MYSQL_IMAGE=mysql:8.4.13 MATRIX_TIER=smoke ./scripts/matrix-e2e.sh   # the source is a MySQL 8.4
MATRIX_MYSQL_IMAGE=mysql:5.7.44 MATRIX_TIER=smoke ./scripts/matrix-e2e.sh   # the source is a MySQL 5.7
```

| The version | What it means for the capture |
| --- | --- |
| 5.7 | the binary log is off by default (the driver turns it on) and the server does not know the metadata of the rows of the binlog (`binlog_row_metadata`): the capture rebuilds the schema of a table out of the JDBC metadata, and it blocks on the rows of the window of a DDL that ran while it was not reading |
| 8.0 | the baseline: the statement that tells the current binlog position is `SHOW MASTER STATUS` |
| 8.4 | the statement was renamed (`SHOW BINARY LOG STATUS`): the capture asks for both names, so that it reads the position of the source whatever its version is |
| 9.x | the GTID mode of MySQL is on by default: every transaction carries a GTID, even when the capture reads the binlog in the file/pos mode. The mode of the capture follows its configuration and not the set of transactions that the offset storage holds |

The continuous integration runs the matrix against the 8.0, the 8.4 and the 9.7 (the pairwise array
on every pull request, the whole matrix every night) and the key combinations against the 5.7:
the last version is there to catch the gaps of a version, not to cover the matrix again.

## The authentication of the capture

The capture connects to the source without TLS, so the account of the capture authenticates with
`caching_sha2_password` (the plugin of MySQL 8.0 and later, and the only one of 9.x): the
handshake of that plugin exchanges the public key of the server, and the server has to be able to
give it. The matrix names the plugin of the account explicitly instead of taking the default of
the server, and every cell checks two things: the plugin of the account is `caching_sha2_password`,
and the source generates the keys of the RSA
(`caching_sha2_password_auto_generate_rsa_keys`). A source before 8.0 does not know the plugin:
the account keeps the plugin of the server (`mysql_native_password`) there, and the cell does not
check the authentication.

## The faults of the cells

The cells of a run share the source and the queue, so a fault on the server itself would break the
other cells as well. Every third cell is therefore put under a **fault**: a toxiproxy sits between
the cell and the source (and between the cell and the queue, when the client of the queue talks to
one server), and the fault is injected into the proxy of that cell alone. The server is never
touched, so the cells that run at the same time do not disturb each other.

The types of the fault rotate over the faulted cells, so that a run that has four of them covers a
network partition (`partition`), a broken connection (`timeout`), a slow source (`latency`) and a
slow link (`bandwidth`).

A faulted cell writes a row while the source does not answer. The cell checks that:

- the fault broke the connection of the capture (the two faults that cut it);
- the capture is connected to the source again when the fault is over;
- the row that crossed the fault is published — no row of the window of the fault is lost;
- the position did not go backwards — the capture resumed where it stopped.

The election and the shared offset of a faulted cell stay on the source itself, so that the fault
of the stream does not move the leadership: the takeovers are verified by their own checks.

The faults are off with `MATRIX_FAULT=none`, the type of them is `MATRIX_FAULT` (a single type for
every faulted cell), and every `MATRIX_FAULT_EVERY`-th cell is the one that is faulted. The
toxiproxy runs in a container (the script starts one when there is none).

## Directory

```bash
cdc/
├── pom.xml                 aggregation + dependencyManagement + pluginManagement
├── mvnw, mvnw.cmd          Maven Wrapper (script only, no jar in the repository)
├── .mvn/
│   ├── jvm.config          the add-exports flags needed by palantir-java-format
│   └── wrapper/            maven-wrapper.properties (Maven version + distribution URL)
├── docs/                  the documents of the details (the readme is the front page)
├── cdc-model/              contract constants and DTOs (and the reader of the JSON of MySQL)
├── cdc-spi/                the Java SPI of the extension points (offset storage + leader election + message queue + the landing of the sink)
├── cdc-tls/                the TLS material of the connections to the brokers (no dependency)
├── cdc-mq/                 the JsonCodec of the body (shared by every implementation of the MQ)
├── cdc-mq-kafka/           the Kafka MQ (add-on jar)
├── cdc-mq-redis/           the Redis Streams MQ (add-on jar)
├── cdc-mq-rocketmq/        the RocketMQ MQ (add-on jar)
├── cdc-mysql/              binlog capture kernel (no Solon)
├── cdc-ha-jdbc/            the JDBC implementations of the SPI, MySQL and PostgreSQL (no Solon)
├── cdc-ha-zookeeper/       the ZooKeeper implementations of the SPI (no Solon)
├── cdc-ha-redis/           the Redis implementations of the SPI (no Solon)
├── cdc-capture/            Solon application #1 (capture)
├── cdc-sink/               Solon application #2 (sink)
├── cdc-sink-jdbc/          the generic JDBC landing of the sink (add-on jar)
├── cdc-sink-postgresql/    the PostgreSQL landing of the sink (add-on jar)
├── cdc-sink-es/            the Elasticsearch landing of the sink (add-on jar)
├── scripts/ha-e2e.sh       the end-to-end verification of the HA mode
├── scripts/ha-cluster-e2e.sh the end-to-end verification of the cluster of the capture (three replicas, the split brain)
├── scripts/e2e-chaos.sh    the chaos test (the writes, the failovers, the schema changes)
├── scripts/e2e-report.py   the verification and the summary report of the chaos test
├── scripts/redis-stream.py the tiny RESP client the e2e scripts use to look into the Redis (and to publish a message into it)
├── scripts/rocketmq-e2e.sh the end-to-end verification of the RocketMQ implementation of the MQ
├── scripts/sink-e2e.sh     the end-to-end verification of the landings of the sink
├── scripts/sink-e2e-report.py the summary report of the end-to-end verification of the landings
├── scripts/docker-e2e.sh   the end-to-end verification of the images (the capture and the sink run in a container)
├── scripts/matrix-e2e.sh   the end-to-end verification of the combinations (the queue, the HA mode, the landing)
├── scripts/matrix-e2e-report.py the summary report of the end-to-end verification of the combinations
├── scripts/lib/            the adapters of the axes of the matrix (the queue, the HA mode, the landing, the position mode) and the source of the run (the version of MySQL)
├── scripts/lib/toxiproxy.sh the adapter of the toxiproxy (the faults of the source)
├── scripts/check-distribution.py the verifier of the jars of the distribution (the same class with different bytes in two jars)
├── scripts/dist-e2e.sh      the end-to-end verification of the distributions of the release (the capture and the sink of the archives run)
├── dist/                  the files of the distribution: the scripts of the service and its readme
├── dist/bin/              the scripts of the service (start, stop, status, restart, logs), shared by the capture and the sink
├── dist/README.md         the readme of the distribution
├── .github/workflows/      the continuous integration (the build, the chaos test, the backends, the matrix)
├── .github/workflows/release.yml the release: a tag builds the archives and puts them on the release page
└── cdc-capture/Dockerfile, cdc-sink/Dockerfile
```

## Packaging and image

```bash
./mvnw clean package -DskipTests
docker build -t cdc-capture:0.1.1 cdc-capture
docker build -t cdc-sink:0.1.1 cdc-sink
```

The build produces the archives of the distribution as well: `cdc-capture/target/cdc-capture-<version>-bin.tar.gz`
and `cdc-sink/target/cdc-sink-<version>-bin.tar.gz`. They hold the fat jar, the add-ons, the
configuration and the scripts of the service (see
[The distribution](../README.md#the-distribution-the-archives-of-the-release)).

The release is made by a tag: pushing `v0.1.1` builds the project, checks that the version of the
tag is the version of the project, checks that the jars of the archives do not conflict, **runs the
archives** (the capture of the archive reads the binlog of MySQL and publishes the messages in the
Redis, the sink of the archive reads them back and lands the rows in a MySQL), and puts the two
archives (and the SHA-256 of them) on the release page. The job is idempotent: a release that is
already there gets its assets uploaded again. Nothing is published when the archives do not run.

```bash
./mvnw versions:set -DnewVersion=0.1.1   # the version of the project
git tag v0.1.1 && git push origin main --tags
```

The base image is `eclipse-temurin:21-jre-noble` (Ubuntu 24.04 LTS, glibc 2.39, Temurin JRE 21).
It ships the tzdata, so `-Duser.timezone=Asia/Shanghai` resolves inside the container.

The images carry a **health check**: it asks the application whether it can do its work
(`GET /ready`, not `GET /health`, which only tells that the process is alive). The check runs
every 30s and the container is marked unhealthy when the application answers 503 — a sink whose
destination cannot be reached says so instead of looking healthy and landing nothing. The
address of the check is in `CDC_HEALTH_URL` (`http://localhost:8090/ready` for the capture,
`http://localhost:8091/ready` for the sink): change it when the port of the application is not
the default one.

The capture image must mount `/app/data` (the offset file), otherwise a restart replays. In the
HA mode the offset lives in a JDBC database (`offset-store=jdbc`), in ZooKeeper
(`offset-store=zookeeper`) or in Redis (`offset-store=redis`), so the volume is not needed there.
The container runs as the unprivileged user `cdc` (uid 10001), so a **bind mount** has to be
writable by that uid; a named volume inherits the ownership of the image and works as is.

The backends of the HA mode are **not** in the image: the jar of the capture ships the file offset
storage and no election. The backend jar is mounted into `/app/lib`, which the launcher of the
image (`/app/bin/cdc-capture`) puts on the classpath:

```bash
docker run -d --name cdc-capture \
  -v /data/cdc-capture:/app/data \
  -v /opt/cdc/cdc-ha-jdbc.jar:/app/lib/cdc-ha-jdbc.jar:ro \
  -e CDC_ARGS="--cdc.capture.ha.elector=jdbc --cdc.capture.offset-store=jdbc" \
  -p 8090:8090 cdc-capture:0.1.1
```

The image has no ZooKeeper client either: `cdc-ha-zookeeper.jar` bundles it, so it is mounted the
same way (`cdc-ha-redis.jar` bundles the Redis client in the same way). A third-party
implementation of an extension point (an offset storage for etcd, an election for consul, ...) is
added the same way — the SPI contracts live in `cdc-spi`, which depends on nothing but `cdc-model`.

**The same holds for the message queue**: **no implementation is built into the images** —
`cdc-mq-kafka.jar`, `cdc-mq-redis.jar` and `cdc-mq-rocketmq.jar` bundle their client, so one of
them is mounted into `/app/lib` of the capture and of the sink, and the type of the queue is
chosen with a configuration key:

```bash
docker run -d --name cdc-capture \
  -v /data/cdc-capture:/app/data \
  -v /opt/cdc/cdc-mq-rocketmq.jar:/app/lib/cdc-mq-rocketmq.jar:ro \
  -e CDC_ARGS="--cdc.capture.mq.type=rocketmq --cdc.capture.mq.options.namesrv=10.0.0.9:9876" \
  -p 8090:8090 cdc-capture:0.1.1
```

```bash
# bind mount: the host directory must belong to uid 10001
mkdir -p /data/cdc-capture && chown 10001:10001 /data/cdc-capture
docker run -d --name cdc-capture \
  -v /data/cdc-capture:/app/data \
  -p 8090:8090 cdc-capture:0.1.1
```

**The landings of the sink are not in the image either**: `cdc-sink-jdbc.jar` (or
`cdc-sink-postgresql.jar`, or `cdc-sink-es.jar`) is mounted into `/app/lib` of the sink, the same
way as the add-on of the message queue, and the type of the landing is chosen with a configuration
key:

```bash
docker run -d --name cdc-sink \
  -v /opt/cdc/cdc-sink-jdbc.jar:/app/lib/cdc-sink-jdbc.jar:ro \
  -e CDC_ARGS="--cdc.sink.sink.type=jdbc --cdc.sink.sink.options.url=jdbc:mysql://10.0.0.9:3306/demo" \
  -p 8091:8091 cdc-sink:0.1.1
```

The images are built and verified by the continuous integration on every push and pull request of
`main` (the job `docker`): the two of them are built, the capture and the sink run in a container
of their own, they become ready, their health check succeeds, the process runs as the unprivileged
user, and a row of the source lands in the destination through them. The script runs on a local
machine as well:

```bash
./scripts/docker-e2e.sh
```

It needs docker, a running MySQL on 127.0.0.1:3306 (root/root), a running Redis on
127.0.0.1:6379, the built jars and the mysql client.
