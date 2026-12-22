# cdc —— Lightweight MySQL CDC (Solon + debezium mysql-binlog-connector-java)

Streams MySQL binlog change events to an MQ in real time, where horizontally scalable sinks
consume them and persist the data.

Two ordinary processes: the capture reads the binlog and writes the messages to the queue, the
sinks read the queue and land the rows — no checkpoint, no savepoint, no job manager, no
operator per table.

```bash
                ┌──────────────────────────────┐        ┌─────────────────────────┐
 MySQL binlog   │  cdc-capture (one process)   │        │  cdc-sink (N replicas)  │
 ──────────────►│  BinaryLogClient → decode →  │──────► │  consumer group → sink  │
   (file/pos)   │  tx boundary → MQ producer   │   MQ   │  (parallel by partition)│
                └──────────────────────────────┘        └─────────────────────────┘
                            │  (SPI: kafka | redis | rocketmq | ...)
                            │  the Redis Streams need nothing but a Redis
```

**capture captures one stream, but it can be replicated for availability**: the binlog dump is one
ordered stream on the server side and cannot be sharded there, so only **one** capture replica
captures at a time. Several replicas can be deployed though — they compete for the lock of the
coordination database (the source MySQL by default), the winner captures, the others wait in
standby and take over when it dies (see
[High availability](docs/high-availability.md#high-availability-leader-election)).
**sink scales freely**: several replicas share one consumer group and work in parallel per topic
partition; the concurrency ceiling = the number of partitions.
**the offset storage, the leader election and the message queue are Java SPI implementations**: they
are **add-on jars** — the capture ships with none of them, and dropping `cdc-ha-jdbc` /
`cdc-ha-zookeeper` / `cdc-ha-redis` (or one of your own) into the `lib/` directory turns the HA mode
on, without touching the capture (see [Extension points](docs/extension-points.md#extension-points-java-spi)).
(**the archives of the release ship all of them in `lib/`: see
[The distribution](#the-distribution-the-archives-of-the-release)**)
**the message queue is pluggable the same way**: Kafka, the Redis Streams and RocketMQ are
implementations of one contract, and switching from one to another is a configuration change only
(`--cdc.capture.mq.type=rocketmq`); the wire format does not change. **None of them is built in**:
`cdc-mq-kafka.jar`, `cdc-mq-redis.jar` and `cdc-mq-rocketmq.jar` are dropped into the `lib/`
directory of the capture and of the sink.
**the landing of the sink is pluggable too**: the built-in one writes the changes to the log, and
the others (a JDBC database, a PostgreSQL, Elasticsearch, ...) are add-on jars in the `lib/`
directory of the sink (`--cdc.sink.sink.type=jdbc`, `postgresql` or `es`).
**the versions of MySQL**: the capture reads the binlog of MySQL 5.7, 8.0, 8.4 and 9.x — the LTS
versions and the one that is still in the field — and the end-to-end matrix runs against every one
of them (see [The matrix of the combinations](docs/development.md#the-matrix-of-the-combinations)).

---

## The documentation

- [Wire format contract](docs/wire-format.md) — the contract of the messages that travel from the
  capture to the sink: the topic, the body, the key, the headers and the schema of the table.
- [High availability (leader election)](docs/high-availability.md) — the HA mode: the leader
  election, the backends of it, the fencing token and the takeover.
- [Extension points (Java SPI)](docs/extension-points.md) — the four contracts of the SPI and the
  way to write an implementation of them.
- [Semantics and operational notes](docs/operations.md) — the semantics of the stream and the notes
  of the operation: the delivery, the poison messages, the backpressure, the snapshot and the
  resumption of the offset.
- [Development](docs/development.md) — the build of the project, the formatting, the matrix of the
  end-to-end test and the packaging.

---

## Modules

| Module             | Dependencies                               | Responsibility                                                                                                      |
| ------------------ | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------- |
| `cdc-model`        | none                                       | contract constants and DTOs: `OpType` / `CdcHeaders` / `TopicNaming` / `MessageBody` / `BinlogOffset` / `CdcRecord`, and the reader of the JSON of MySQL |
| `cdc-spi`          | model                                      | **Java SPI** of the extension points: offset storage + leader election + message queue + the landing of the sink (`ServiceLoader`, **no Solon**) |
| `cdc-tls`          | none                                       | the TLS material of the connections to the brokers (the socket factory and the parameters), **no dependency at all** |
| `cdc-mq`           | model, jackson                             | the part of the message queue that every implementation shares: the `JsonCodec` of the body                          |
| `cdc-mq-kafka`     | spi, model, kafka-clients                  | the Kafka MQ (**add-on jar**)                                                                                        |
| `cdc-mq-redis`     | spi, model, jedis                          | the Redis Streams MQ (**add-on jar**)                                                                                |
| `cdc-mq-rocketmq`  | spi, model, rocketmq-client                | the RocketMQ MQ (**add-on jar**)                                                                                     |
| `cdc-mysql`        | model, binlog-connector, mysql-connector-j | capture kernel (**no Solon**, unit-testable with plain JUnit)                                                       |
| `cdc-ha-jdbc`      | spi, mysql-connector-j, postgresql         | the JDBC backend of the HA mode: shared offset storage + leader election on **any** JDBC database (**no Solon**)    |
| `cdc-ha-zookeeper` | spi, curator, jackson                      | the ZooKeeper backend of the HA mode: shared offset storage + leader election (**no Solon**)                        |
| `cdc-ha-redis`     | spi, jedis                                 | the Redis backend of the HA mode: shared offset storage + leader election (**no Solon**)                             |
| `cdc-capture`      | model, spi, mq, mysql, solon | Solon application #1: capture + publish (shaded jar)                                                          |
| `cdc-sink`         | model, spi, mq, solon | Solon application #2: consume + land (shaded jar); the built-in landing is `log`                                  |
| `cdc-sink-jdbc`    | spi, model, mysql-connector-j | the **generic JDBC landing** of the sink (**add-on jar**): the table of the destination is built out of the schema of the source, the rows are upserted by the primary key |
| `cdc-sink-postgresql` | spi, model, cdc-sink-jdbc, postgresql | the **PostgreSQL landing** of the sink (**add-on jar**): the fast path of `COPY`, the types of PostgreSQL and the DDL of MySQL translated |
| `cdc-sink-es`      | spi, model, elasticsearch-rest-client | the **Elasticsearch landing** of the sink (**add-on jar**): the bulk API, the mapping derived from the schema of the source |

The dependency direction is one-way and acyclic: `cdc-model ← cdc-spi ← cdc-capture`,
`cdc-model ← cdc-mq ← cdc-capture`, `cdc-model ← cdc-spi ← cdc-mq-{kafka,redis,rocketmq}`,
`cdc-mysql → cdc-capture`, and `cdc-sink` only depends on `cdc-model` + `cdc-spi` + `cdc-mq` (capture
and sink do not depend on each other, so they can be deployed and scaled separately). The landings
are add-on jars on the other side of the same arrow: they depend on `cdc-spi` (and `cdc-model`),
never on `cdc-sink`.

`cdc-spi` depends on nothing but `cdc-model`: an implementation of an extension point (an offset
storage for etcd, an election for redis, a message queue for Pulsar, ...) only needs that one
module, not the whole application.

**The `cdc-ha-*` modules are the backends of the HA mode, and they are add-on jars.** Each one
implements the two contracts of the SPI — the shared offset storage and the leader election — on
top of one system, and the capture picks the backend by name
(`--cdc.capture.offset-store=zookeeper`, `--cdc.capture.ha.elector=jdbc`). They are
interchangeable: a deployment that runs `cdc-ha-zookeeper` today and `cdc-ha-etcd` tomorrow only
changes the configuration. The name of the backend is the name of the system, not of the module:
the **type** stays `zookeeper` (or `etcd`), whatever the jar is called. The `jdbc` backend is the
one exception: it covers a whole family of databases (MySQL, PostgreSQL, ...), and **the JDBC URL
decides which one** — see [High availability](docs/high-availability.md#high-availability-leader-election).

**The capture does not depend on any backend**: the fat jar ships the file offset storage and no
election, so the default deployment has **no HA** at all. The backends are put into the `lib/`
directory next to the jar (see [High availability](docs/high-availability.md#high-availability-leader-election)), and the
launcher puts that directory on the classpath. The capture discovers them with the `ServiceLoader`,
so a backend of your own works the same way — one jar, one service file, no code change.

**The `cdc-mq-*` modules are the implementations of the message queue, and they follow the same
rule.** **No implementation is built in: they are all add-on jars** (`cdc-mq-kafka.jar`,
`cdc-mq-redis.jar`, `cdc-mq-rocketmq.jar`; each of them bundles its client, so a single jar is
enough). The type of the queue is therefore required, and the applications pick the
implementation by name (`--cdc.capture.mq.type=rocketmq`, `--cdc.sink.mq.type=rocketmq`) and read
the options of the implementation from their own namespace
(`--cdc.capture.mq.options.namesrv=...`), so a configuration can carry the options of several
implementations at the same time and every one of them ignores the keys it does not know.

**The landing of the sink follows the same rule.** The built-in one is `log` (the changes are
written to the log), the others are add-on jars that are dropped into the `lib/` directory of the
sink (`--cdc.sink.sink.type=jdbc`, the options of the implementation are read from
`cdc.sink.sink.options.*`). Three of them ship with the project:

| Jar                       | Type         | What it does                                                                                           |
| ------------------------- | ------------ | ------------------------------------------------------------------------------------------------------ |
| `cdc-sink-jdbc.jar`       | `jdbc`       | the generic landing: any JDBC database, the dialect is detected from the live connection               |
| `cdc-sink-postgresql.jar` | `postgresql` | the specialized landing: the fast path of `COPY`, the types of PostgreSQL, the DDL of MySQL translated |
| `cdc-sink-es.jar`         | `es`         | the landing in Elasticsearch: the bulk API, the mapping derived from the schema of the source          |

The contract of the landing is the fourth extension point of the SPI — see
[Extension points](docs/extension-points.md#extension-points-java-spi).

---

## The distribution (the archives of the release)

The release page offers two archives: `cdc-capture-<version>-bin.tar.gz` and
`cdc-sink-<version>-bin.tar.gz`. They hold the application, **all of its add-ons** and the scripts
of the service, so a machine runs the pipeline without maven and without copying jars around.

```bash
curl -LO https://github.com/dyrnq/cdc/releases/download/v0.1.1/cdc-capture-0.1.1-bin.tar.gz
tar xzf cdc-capture-0.1.1-bin.tar.gz
cd cdc-capture-0.1.1
```

```text
cdc-capture-0.1.1/
├── cdc-capture.jar     the application itself (the fat jar)
├── bin/
│   ├── cdc-capture     the launcher (the foreground: it is what a container runs)
│   ├── start.sh        starts the application in the background
│   ├── stop.sh         stops it
│   ├── status.sh       tells whether it runs (the exit code says it too)
│   ├── restart.sh      stops it and starts it again, with the arguments of the last start
│   └── logs.sh         follows the log
├── conf/app.yml        the configuration: the copy that is meant to be edited
├── lib/                the add-ons, with the libraries they need
├── LICENSE
└── README.md           the readme of the distribution
```

**The add-ons are all there**: `lib/` holds the implementations of the message queue (Kafka, the
Redis Streams, RocketMQ), the backends of the HA mode (a JDBC database, Redis, ZooKeeper) and the
landings of the sink (a JDBC database, PostgreSQL, Elasticsearch). The configuration names the one
that is used (`cdc.capture.mq.type`, `cdc.capture.offset-store`, `cdc.capture.ha.elector`,
`cdc.sink.sink.type`), the others are simply not opened. The archive is big (about 158 MB for the
capture and 139 MB for the sink, the RocketMQ client alone is 100 MB of it) — that is the price of
a distribution that needs nothing but a JRE.

**The configuration is a file of its own**: `conf/app.yml` is loaded on top of the one in the jar,
so it can be edited without touching the jar, and every option of it can also be given on the
command line, which then has the priority:

```bash
./bin/start.sh --cdc.capture.mysql.host=10.0.0.9 --cdc.capture.mysql.username=cdc
```

The scripts of the service are the same for the capture and for the sink: they find the
application by the name of its jar. `start.sh` refuses to start a second copy, writes the pid to
`run/<app>.pid` and the log to `logs/<app>.log`, and `restart.sh` repeats the arguments of the
last start.

**The two sides of a pipeline must agree**: the capture publishes the changes and the sink reads
them back, so the same queue (`cdc.capture.mq.type` and `cdc.sink.mq.type` are the same value),
the same broker (the same host) and the same environment (`cdc.capture.mq.env` and
`cdc.sink.mq.env`, it decides the namespace of the topics) are needed, or the sink waits for ever.
The line of the log that says that the producer (or the consumer) is created names the broker
that the side reaches: the two lines must be the same. A sink that subscribes to no topic says it
in its log.

The libraries that several add-ons share (netty, gson, guava, the compression libraries, ...) are
pinned to one version in the pom of the parent: on the classpath of the distribution they are the
same bytes in every jar, so the order in which the JVM expands the wildcard of the classpath does
not matter. The build proves it (`scripts/check-distribution.py` compares the jars of the
distribution byte by byte, and the release fails when a class is in two jars with different bytes).

**The archives are run before they are published**: the release pipeline unpacks them and lets the
capture of the archive read a binlog and publish the messages in the Redis, and the sink of the
archive read them back and land the rows in a MySQL (`scripts/dist-e2e.sh`). An archive that does
not run never reaches the release page.

---

## Quick start (local MySQL + Redis Streams)

> **Or from the release archive**: the archives hold the add-ons already, so the steps below that
> copy the jars into `lib/` are not needed — unpack the archive, edit `conf/app.yml`, and run
> `./bin/start.sh` (see [The distribution](#the-distribution-the-archives-of-the-release)).

The Redis Streams implementation of the message queue needs nothing but a Redis
(`docker run -d --name redis -p 6379:6379 redis:7-alpine`); it is the shortest way to see the whole
pipeline run locally.

### 1. Prepare the account

```bash
CREATE DATABASE IF NOT EXISTS demo;
CREATE TABLE demo.t_order(
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no VARCHAR(64) NOT NULL,
  amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
  qty INT NOT NULL DEFAULT 0,
  born_at DATETIME(3) NULL, pay_date DATE NULL, biz_time TIME(3) NULL,
  payload VARBINARY(64) NULL, note TEXT NULL,
  status VARCHAR(16) NOT NULL DEFAULT 'new',
  PRIMARY KEY(id), UNIQUE KEY uk_order_no(order_no)) ENGINE=InnoDB;

-- the source has to send the whole row (the default of MySQL is MINIMAL, and then the columns
-- that did not change are not in the image of a row: the landing would write them as NULL)
SET GLOBAL binlog_row_image='FULL';

-- capture account: it must be able to read the binlog and read the table schema
CREATE USER IF NOT EXISTS 'cdc'@'%' IDENTIFIED BY 'cdc123';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc'@'%';
GRANT SELECT ON *.* TO 'cdc'@'%';          -- ← without this line the schema cannot be read and the capture blocks on the rows
FLUSH PRIVILEGES;
```

> **Granting only the REPLICATION privileges is not enough**: the column names are not in the
> binlog, so they have to come from JDBC `DatabaseMetaData`. Without the SELECT privilege
> `getColumns()` returns empty, and the schema guard then decides
> "the columns of the binlog ≠ the columns of the source": the rows **cannot be decoded**, so
> they are not consumed (the capture cuts the connection and reads the transaction again — it
> prefers to block to misaligning them). The `schema.mismatch` / `schema.blocked` values in
> `/status` are exactly this counter.

> **The source should send the column names of the position**: with `binlog_row_metadata=FULL` the
> TABLE_MAP event of the binlog carries them, and the capture can rebuild the schema of a position
> that lies before a DDL (see [Table schema guard](docs/operations.md#table-schema-guard)). The types of the columns
> the source still knows come from the JDBC, so the SELECT privilege is needed either way; a
> column that the source dropped after the position has no type in the JDBC any more, and the
> binlog carries its own.

> **The source has to send the whole row**: with `binlog_row_image=FULL` every column of a row is
> in the image of the row. With `MINIMAL` (the default of MySQL) the columns that did not change
> are not there, and their value is **not known** — it is not NULL: the landing would write them
> as NULL and destroy the values of the destination. The capture does not publish such a row and
> does not start with such a source (see
> [The row image of the source](docs/operations.md#the-row-image-of-the-source)).

### 2. Start capture

```bash
./mvnw clean install -DskipTests

# The implementation of the message queue is an add-on: no implementation is built in, the jar
# is dropped into the lib/ directory (the launcher puts that directory on the classpath).
mkdir -p cdc-capture/lib cdc-sink/lib
cp cdc-mq-redis/target/cdc-mq-redis.jar cdc-capture/lib/
cp cdc-mq-redis/target/cdc-mq-redis.jar cdc-sink/lib/

./cdc-capture/bin/cdc-capture \
  --cdc.capture.mysql.host=127.0.0.1 \
  --cdc.capture.mysql.username=cdc --cdc.capture.mysql.password=cdc123 \
  --cdc.capture.mysql.server-id=10001 \
  --cdc.capture.mysql.include-databases=demo \
  --cdc.capture.mq.type=redis --cdc.capture.mq.options.host=127.0.0.1 \
  --cdc.capture.offset-options.path=./data/cdc-offset.json
```

When `--cdc.capture.mysql.binlog-filename/position` is not passed:
resume from the offset file first → if there is no offset file, start from the current position of
MySQL ("from now on").

This is the **default deployment**: one capture, a local file offset, no HA. The HA mode needs a
backend jar in the `lib/` directory and the launcher, which puts that directory on the classpath
(see [High availability](docs/high-availability.md#high-availability-leader-election)).

### 3. Start sink

```bash
./cdc-sink/bin/cdc-sink \
  --cdc.sink.mq.type=redis --cdc.sink.mq.options.host=127.0.0.1 \
  --cdc.sink.mq.env=PROD
```

### 4. Generate some data

```bash
INSERT INTO demo.t_order(order_no,amount,qty,born_at,pay_date,biz_time,payload,note)
VALUES('A001',12345.6789,3,'2024-01-15 13:45:30.123','2024-01-15','13:45:30.123',UNHEX('DEADBEEF'),'hello');
UPDATE demo.t_order SET amount=999.0001,qty=9 WHERE order_no='A001';
DELETE FROM demo.t_order WHERE order_no='A001';
```

The sink log prints:

```bash
[SINK] topic=flink.demo.t_order op=insert db=demo table=t_order key=v2:i1:1 ts=1796098345000
  row={"id":1,"order_no":"A001","amount":12345.6789,"qty":3,
       "born_at":"2024-01-15T13:45:30.123000Z","pay_date":"2024-01-15",
       "biz_time":"13:45:30.123000Z","payload":"3q2+7w==","note":"hello",
       "status":"new","__cdc_f_ts":1796098345423}
```

Those lines are written by the built-in landing `log` (`cdc.sink.sink.type`, the default): it proves
the whole pipeline without a destination. A real destination (a JDBC database, Elasticsearch, an
Iceberg table, ...) is an add-on jar in the `lib/` directory of the sink — see
[the landings of the sink](docs/extension-points.md#the-landings-of-the-sink).

**What the Redis Streams look like**: the CDC topic is the key of the stream
(`flink.demo.t_order`), the body is the field `body`, the key of the message is the field `key` and
every header becomes a field of its own (the same way the Kafka implementation puts them into the
headers of the record):

```bash
XRANGE flink.demo.t_order - +
1) 1) "1755000000000-0"
   2) 1) "body"
      2) "{\"op\":0,\"row\":{\"id\":1,\"order_no\":\"A001\",...}}"
      3) "key"
      4) "v2:i1:1"
      5) "cdc.db"
      6) "demo"
      7) "cdc.table"
      8) "t_order"
```

The topics that have been published are also written into a sorted set (`cdc:topics`): Redis has no
topic directory, so that set is what the consumer resolves its subscription pattern from. The score
of a topic is the time of its last message, so the topics that are not published any more can be
cleaned up (see `registry-ttl-seconds`).

The entries of a stream are **not trimmed by default**: the producer writes them, it never deletes
them. A deployment that cannot let the streams grow has to set `maxlen` (the length of a stream at
most) or `maxlen-age-seconds` (how long an entry is kept). The trimming of Redis does not know the
pending list of the consumer groups, so the producer bounds it: **the entries that a group has not
read yet are never dropped** — neither the ones that were delivered but not acknowledged, nor the
ones that were never delivered. The bound is the oldest entry that a group has not consumed, and
it never goes backwards. A sink that is behind therefore holds the stream above its cap: the
producer warns about it instead of dropping the messages it had not consumed yet (see
[the known limitations](#known-limitations)). A stream that has **no consumer group at all** is not
trimmed either: nobody has read its entries, so all of them are still to be read, and the
trimming waits for a group. The check of the consumer groups and the trimming are **one atomic
operation** (a Lua script of Redis): the groups are read again inside it, and the trimming is
skipped when the stream changed under the check. A sink that starts at the same moment as the
trimming (a consumer group that reads from the first entry) therefore keeps the entries that it
has to read, and a message that is written at the same moment is not dropped either. An entry
whose content was trimmed before it could be
read is acknowledged by the consumer and reported as a loss: it goes to the dead letter of the
sink, and the partition moves on.

### 5. Switch to Kafka

The wire format stays exactly the same, only the transport layer changes. The Kafka
implementation is an **add-on jar** as well: it is dropped into the `lib/` directory next to the
capture and the sink (the launcher puts that directory on the classpath).

```bash
cp cdc-mq-kafka/target/cdc-mq-kafka.jar cdc-capture/lib/
cp cdc-mq-kafka/target/cdc-mq-kafka.jar cdc-sink/lib/
```

```bash
# capture
--cdc.capture.mq.type=kafka --cdc.capture.mq.options.bootstrap-servers=10.0.0.9:9092 \
--cdc.capture.mq.options.topic-partitions=4
# sink
--cdc.sink.mq.type=kafka --cdc.sink.mq.options.bootstrap-servers=10.0.0.9:9092 \
--cdc.sink.mq.group-id=cdc-sink
```

When the topic does not exist, capture creates it automatically (partition count =
`topic-partitions`), and **the number of partitions is the concurrency ceiling of the sink**.

Creating a topic waits for the broker (up to 30 seconds). When the broker is unreachable,
that wait is **not paid by every record**: the failure is remembered, and the topic is not
created again for `ensure-topic-retry-ms` (30 seconds by default). The records in between go
straight to the send, which fails right away — the batch is retried, and the topic is created
on the next attempt.

### 6. Switch to RocketMQ

The RocketMQ implementation is an **add-on jar** as well: it is dropped into the `lib/` directory
next to the capture and the sink (the launcher puts that directory on the classpath).

```bash
cp cdc-mq-rocketmq/target/cdc-mq-rocketmq.jar cdc-capture/lib/
cp cdc-mq-rocketmq/target/cdc-mq-rocketmq.jar cdc-sink/lib/
```

Then the same two processes, with a different type and the options of the implementation:

```bash
# capture
--cdc.capture.mq.type=rocketmq --cdc.capture.mq.options.namesrv=10.0.0.9:9876
# sink
--cdc.sink.mq.type=rocketmq --cdc.sink.mq.options.namesrv=10.0.0.9:9876 \
--cdc.sink.mq.group-id=cdc-sink
```

Three things differ from Kafka on the wire, and all of them are handled by the implementation:

- **RocketMQ does not accept dots in the name of a topic** (`flink.demo.t_order` is not a legal
  name). The implementation maps the CDC topic to a physical one by replacing the dots with
  dashes (`flink-demo-t_order`) and maps it back when it consumes, so the topic of the CDC topic
  space stays the same. The separator is configurable (`topic-separator`).
- **A table whose name holds the separator gets a topic of its own.** Replacing the dots alone
  would put `flink.demo.t-order` and `flink.demo-t.order` on the same topic
  (`flink-demo-t-order`), and the sink would land the changes of a table it did not subscribe
  to. The separator (and every character the broker does not accept) is therefore **escaped** in
  the physical name: `flink.demo.t-order` becomes `flink-demo-t%Sorder`. The escape is
  reversible, so the topic of a message and the pattern of the sink stay exact. **The topics of
  the tables whose name holds the separator change** — the messages that are already in the old
  topic stay there, and the sink has to consume that topic once more to get them.
- **RocketMQ has no key based routing**: `Message.setKeys(...)` alone does not choose the queue.
  The implementation selects the queue by the key (the primary key of the row), so **the changes
  of one row keep their order** — the same guarantee the partition assignment gives in Kafka.

**The answer of the broker is checked.** The send is synchronous, so the broker has answered when
it returns, but the answer can be that the message was **not stored**: the master did not flush it
to the disk in time (`FLUSH_DISK_TIMEOUT`), or it did not wait for the slave
(`FLUSH_SLAVE_TIMEOUT`, `SLAVE_NOT_AVAILABLE`). The client does not send such a message again
(the option `retryAnotherBrokerWhenNotStoreOK` is off by default), and it is lost when the master
dies. The implementation treats such an answer as a **failure**: the batch is sent again and the
offset does not move past it. The message is then delivered twice instead of being lost.

The consumer of the sink takes the topics from the name server, so a topic that appears while the
sink runs is picked up by the periodic refresh (a poll of the name server every ten seconds). A
topic that was just created only reaches the name server when the broker registers it (every
thirty seconds), so the first changes of a new table can wait up to forty seconds before the sink
consumes them — the messages are not lost, they are just late.

**A landing that is slower than `ack-timeout-ms` (10 minutes by default) makes the broker deliver
the message again.** The consumer asks the broker for a redelivery when the sink has not landed
the message in time, so that a sink that hangs does not block the queue for ever. The landing
therefore has to be **idempotent** (the JDBC landing uses an upsert by the primary key). The
consumer keeps only the newest delivery of a message: the list of the delivered messages does not
grow with every redelivery, and a message that was delivered again is not acknowledged twice.

**The capture streams the changes, it does not copy the rows that are already there.** The first
start of a table is a snapshot (the rows as they are) followed by the increments (the changes that
come after it). The snapshot belongs to the operator — the procedure is in
[The first start: the snapshot of the source](docs/operations.md#the-first-start-the-snapshot-of-the-source).

---

## Configuration

There are three configuration sources, from the lowest to the highest priority:
the `app.yml` on the classpath → an external configuration file (`-Dcdc.config=/path/app.yml` or
the environment variable `CDC_CONFIG`) → the command line arguments
(`--cdc.capture.mysql.host=...`).

### capture (`cdc.capture.*`)

| Option                                                  | Default                  | Description                                                                                                                                                              |
| ------------------------------------------------------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `cdc.capture.mysql.host` / `port`                       | `127.0.0.1` / `3306`     | the address of the source database                                                                                                                                       |
| `cdc.capture.mysql.username` / `password`               | —                        | the account (needs REPLICATION SLAVE/CLIENT + SELECT)                                                                                                                    |
| `cdc.capture.mysql.server-id`                           | `10001`                  | the replica server-id, **it must differ from the other replicas on the same master and must not equal the server-id of the master**                                      |
| `cdc.capture.mysql.binlog-filename` / `binlog-position` | empty                    | the explicit starting position; when empty it falls back to "offset file → current position"                                                                             |
| `cdc.capture.mysql.gtid-set`                            | empty                    | when it is not empty, switch to GTID mode; it is the position of the **first** start — the capture adds the GTIDs it executes to it, and on a restart the set of the offset storage is merged into it |
| `cdc.capture.mysql.include-databases`                   | empty                    | the databases to include, **comma separated**, empty = all. **DDL goes through this filter as well** (database-level DDL is judged by the database only, table-level DDL by database + table) |
| `cdc.capture.mysql.include-tables` / `exclude-tables`   | empty                    | table-level filtering, **comma separated**, supports `db.table` and `*` wildcards                                                                                        |
| `cdc.capture.mysql.key-strategy`                        | `PK`                     | `PK` / `ALL` / `NONE`                                                                                                                                                    |
| `cdc.capture.mysql.keep-alive`                          | `false`                  | whether the keepalive of the binlog connector is on; **it is off by default**: the connector reconnects on its own **with the same server-id** (the source then closes the connection of the capture) and it reads the stream again **from the position it started at**, so everything that was published in between is published a second time; the capture watches the connection itself, see `silence-timeout` |
| `cdc.capture.mysql.heartbeat-interval`                  | `10000`                  | how often the source sends its heartbeat (ms); it is the proof that the binlog connection is alive, even when nobody writes to the database; `0` switches it off                                          |
| `cdc.capture.mysql.silence-timeout`                     | `60000`                  | how long the source may be silent before the capture cuts the binlog connection and reconnects (ms); the heartbeat of the source is the proof that the connection is alive, and the capture asks the source over JDBC before it cuts it, so that the log tells a broken connection from a source that is gone; `0` switches the check off |
| `cdc.capture.mysql.connect-timeout`                     | `30000`                  | how long the connection to the source may take (ms)                                                                                                                       |
| `cdc.capture.mysql.partial-json`                        | `diff`                   | what the capture does with a JSON column that the source writes as a **difference** (the source runs with `binlog_row_value_options=PARTIAL_JSON`): `diff` (the default, the difference is applied to the document of the image before the change and the row is published with the document of the source) or `reject` (the row is refused, the capture blocks on it and says so) |
| `cdc.capture.mysql.max-transaction-bytes`               | `0`                      | the limit of the size of a transaction (bytes), `0` means no limit; the capture buffers a whole transaction in memory (the rows of a transaction are either all visible or all invisible on the sink side), so a transaction that is bigger than the heap of the capture cannot be read: with a limit the capture **stops on it** (it does not publish it and it does not move the position past it) and says how big it is, instead of dying with an `OutOfMemoryError`; the size is estimated|
| `cdc.capture.mq.type`                                   | (required)               | the implementation of the message queue: `kafka` / `redis` (the Redis Streams) or any other implementation of the Java SPI (`rocketmq`, ...); **no implementation is built in**, they are all add-on jars in `lib/` (`cdc-mq-kafka.jar`, `cdc-mq-redis.jar`, `cdc-mq-rocketmq.jar`); **the sink must name the same queue and reach the same broker** (`cdc.sink.mq.type`) |
| `cdc.capture.mq.env`                                    | `PROD`                   | `PROD` / `TEST`, decides the topic naming                                                                                                                                |
| `cdc.capture.mq.options.*`                              | —                        | the options of the implementation, they depend on the implementation (see [Extension points](docs/extension-points.md#extension-points-java-spi))                                                  |
| `cdc.capture.queue-size`                                | `8192`                   | the bounded queue between the binlog thread and the publishing thread (unit: transaction batches)                                                                        |
| `cdc.capture.progress-log-interval-ms`                  | `60000`                  | how often the progress line is written to the log (ms), `0` switches it off                                                                                             |
| `cdc.capture.offset-persist`                            | `true`                   | whether the offset is persisted                                                                                                                                          |
| `cdc.capture.offset-store`                              | `file`                   | the implementation of the offset storage: `file` (local file, single instance, the only built-in one), `jdbc` (a table of a JDBC database), `zookeeper` (a znode) or `redis` (a hash); the last three are **required by the HA mode** and need their add-on jar in `lib/`; any other Java SPI implementation works too |
| `cdc.capture.stream-id`                                 | empty                    | the identity of the stream: the name under which the offset is stored and the lock of the election is taken; empty means `<host>:<port>` of the source — the address of the source is a bad identity (it changes when the source moves, and two tasks of one source share it), so the identity is written down; changing it means another stream (another offset, another lock) |
| `cdc.capture.offset-missing-policy`                     | `latest`                 | what the capture does when the offset storage holds **no** offset for this stream: `latest` (the default, the capture starts at the current position of the source, the increments of the window are lost) or `fail` (the capture refuses to start and says that the offset of the stream is missing: it has to be restored, or the stream has to be renamed) |
| `cdc.capture.offset-corrupt-policy`                     | `fail`                   | what the capture does when the offset storage holds an offset that cannot be read: `fail` (the default, the capture refuses to start), `earliest` (the capture starts at the oldest binlog file of the source, everything is replayed) or `latest` (the capture starts at the current position of the source, the increments of the window are lost); **the file storage only**, a shared storage that cannot be read always stops the capture |
| `cdc.capture.purged-binlog-policy`                      | `fail`                   | what the capture does when the binlog file of its start position is not on the source any more (the source purged it): `fail` (the default, the capture refuses to start and says that the window has to be loaded again), `earliest` (the capture starts at the oldest binlog file of the source) or `latest` (the capture starts at the current position of the source); the increments of the window are **lost** in the two last cases; **the file/pos mode only** |
| `cdc.capture.offset-options.*`                          | —                        | the options of the offset storage, they depend on the implementation (see [Extension points](docs/extension-points.md#extension-points-java-spi))                                                   |
| `cdc.capture.ha.enabled`                                | unset                    | `true`/`false` forces the HA mode on/off; when it is unset, the mode is on as soon as an election is configured (it requires a **shared** offset storage)                   |
| `cdc.capture.ha.elector`                                | empty                    | the implementation of the leader election: `jdbc` (the advisory lock of a JDBC database), `zookeeper` (the ephemeral nodes), `redis` (a lease on a key) or any other Java SPI implementation; empty = no election, the HA mode is off; the backends are add-on jars in `lib/` |
| `cdc.capture.ha.lock-name`                              | empty                    | the name of the lock; empty means `cdc-capture:<stream-id>`, derived from the identity of the stream                                                                       |
| `cdc.capture.ha.options.*`                              | —                        | the options of the leader election, they depend on the implementation                                                                                                    |
| `cdc.capture.ha.retry-interval`                         | `5000`                   | how often a standby tries to take the lock (ms); it is the fallback of the backends that tell the change of the lock themselves (the ZooKeeper one)                                                                        |
| `cdc.capture.ha.lease-check-interval`                   | `5000`                   | how often the leader verifies that it still holds the lock (ms); it is the fallback of the backends that tell the change of the lock themselves (the ZooKeeper one)                                                                |

### sink (`cdc.sink.*`)

| Option                          | Default          | Description                                                                                   |
| ------------------------------- | ---------------- | --------------------------------------------------------------------------------------------- |
| `cdc.sink.mq.type`              | (required)       | the implementation of the message queue: `kafka` / `redis` (the Redis Streams) or any other implementation of the Java SPI (`rocketmq`, ...); **no implementation is built in**, they are all add-on jars in `lib/`; **the capture must name the same queue and reach the same broker** (`cdc.capture.mq.type`) |
| `cdc.sink.mq.group-id`          | `cdc-sink`       | the consumer group; **the several replicas of the same group are the horizontal concurrency** |
| `cdc.sink.mq.env`               | `PROD`           | it must stay consistent with capture, otherwise the topics do not match                       |
| `cdc.sink.mq.topics`            | empty            | the explicitly subscribed topics; when empty, the matching follows `topic-pattern`            |
| `cdc.sink.mq.topic-pattern`     | `^flink\..*`     | the topic matching rule                                                                       |
| `cdc.sink.mq.options.*`         | —                | the options of the implementation, they depend on the implementation (see [Extension points](docs/extension-points.md#extension-points-java-spi)) |
| `cdc.sink.sink.type`            | `log`            | the implementation of the landing: `log` (the changes are written to the log, the only built-in one) or any other implementation of the Java SPI (`jdbc`, `postgresql`, `es`, ...); the ones that are not built in are add-on jars in `lib/` |
| `cdc.sink.sink.options.*`       | —                | the options of the landing, they depend on the implementation (see [Extension points](docs/extension-points.md#extension-points-java-spi)) |
| `cdc.sink.poll-timeout-ms`      | `1000`           | the timeout of a single poll                                                                  |
| `cdc.sink.retry-backoff-ms`     | `1000`           | the base backoff used to retry a failed processing (exponential backoff, capped at 30s)       |
| `cdc.sink.progress-log-interval-ms` | `60000`      | how often the progress line is written to the log (ms), `0` switches it off                  |
| `cdc.sink.poison-policy`        | `skip`           | what to do with a message that cannot be decoded (a poison message): `skip` (the default: it is logged, counted and skipped, so that the partition is not blocked) or `block` (the batch is retried in place, the partition waits for an operator) |
| `cdc.sink.landing-policy`       | `block`          | what to do with a change that cannot be landed (a landing that fails for good): `block` (the default: the batch is retried in place, the partition waits for an operator) or `skip` (the change goes to the dead letter, the rest of the batch is landed and the offset is committed) |
| `cdc.sink.dead-letter-dir`      | `./data/dead-letter` | the directory of the dead letter: a message that cannot be decoded and a change that cannot be landed are written there (one file per message), so that they are not lost when the sink skips them; empty -> they are only logged and counted |

---

## Security of the connection (TLS and ACL)

The connections to the brokers (the message queue, the shared offset storage, the leader election)
can be encrypted and authenticated. Each implementation has its own options, but they follow the
same shape.

**Kafka** — the properties of the client of Kafka are handed over as they are (see
[the options of an implementation](docs/extension-points.md#the-options-of-an-implementation)), so the TLS of the transport
and the SASL of the ACL are configured that way:

```yaml
cdc:
  capture:
    mq:
      options:
        security.protocol: SASL_SSL
        ssl.truststore.location: /etc/cdc/truststore.jks
        ssl.truststore.password: changeit
        sasl.mechanism: SCRAM-SHA-512
        sasl.jaas.config: "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"cdc\" password=\"secret\";"
```

**Redis** (the message queue over Redis Streams and the backends of the HA mode) — the files of
the deployment are named:

```yaml
cdc:
  capture:
    mq:
      options:
        tls: true
        tls-ca-file: /etc/cdc/ca.pem          # the authority that signed the certificate of the server
        tls-cert-file: /etc/cdc/client.pem    # the certificate of the client (a mutual TLS)
        tls-key-file: /etc/cdc/client.key     # its private key (the PKCS#8 form)
        tls-verify-hostname: true             # the name of the host has to match the certificate
```

- `tls-ca-file` is a PEM file with one or more certificates; without it the truststore of the JVM is
  used (`javax.net.ssl.trustStore` or the `cacerts` of the JDK), so a deployment that already
  configures the JVM does not have to name the files again;
- `tls-cert-file` and `tls-key-file` are only needed for a **mutual TLS**; the certificate of the
  client is the one the server asks for;
- `tls-verify-hostname` is on by default: it is what checks the name of the host against the
  certificate of the server. A deployment that talks to a broker behind an address that does not
  match its certificate has to turn it off explicitly.

The private key is read in the **PKCS#8** form (`openssl pkcs8 -topk8 -in client.key -out
client-pkcs8.key`), and it never leaves the heap: the keystore that holds it is built in memory
with a throwaway password.

**ZooKeeper** (the backends of the HA mode) — the credential of the digest scheme authenticates the
client, and the ACL of the nodes is bound to it:

```yaml
cdc:
  capture:
    offset-store: zookeeper
    offset-options:
      connect: 10.0.0.9:2182           # the secure port of the ensemble
      username: cdc                   # the user of the digest authentication
      auth: the-password-of-the-user
      tls: true
      tls-ca-file: /etc/cdc/ca.pem
    ha:
      elector: zookeeper
      options:
        connect: 10.0.0.9:2182
        username: cdc
        auth: the-password-of-the-user
        tls: true
        tls-ca-file: /etc/cdc/ca.pem
```

- `username` and `auth` have to be set **together**: the credential of the digest scheme is
  `username:auth`, and a half-configured credential would leave the nodes of the backend open to
  everyone, so the backend refuses to start;
- with a credential, the ACL of the nodes is derived from it: the node belongs to the user of the
  credential (`auth:cdc:cdrwa`), the parents included. The identity is expanded by the server out
  of the credential that the client proved, so it does not depend on the algorithm of the digest;
- without a credential the nodes are open to everyone (`world:anyone`), like they were before;
- `acl` sets the ACL of the nodes by hand: the entries are separated by `;` and an entry is
  `scheme:id:permissions`, e.g. `auth:cdc:cdrwa` (the identity of the client that is authenticated,
  whatever the user is) or `digest:cdc:<hash>:cdrwa`, where the hash is
  `base64(sha1("cdc:password"))`. The permissions are the letters `c` (create), `d` (delete), `r`
  (read), `w` (write) and `a` (admin), separated by commas or concatenated;
- the provider of the digest scheme is built into ZooKeeper since 3.5 and it is enabled by default,
  so a recent ensemble needs nothing; an older one needs
  `authProvider.1=org.apache.zookeeper.server.auth.DigestAuthenticationProvider` in its `zoo.cfg`.
  Without it the server cannot bind the nodes to an identity and refuses to create them: the
  backend reports the failure instead of leaving the nodes open to everyone;
- the options of the TLS are the ones of the other implementations (`tls`, `tls-ca-file`,
  `tls-cert-file`, `tls-key-file`, `tls-verify-hostname`).

Unlike the other implementations, the private key of the client of ZooKeeper ends up on the disk:
the client only accepts the key material as **files** (a keystore and a truststore), it knows
nothing about an `SSLContext`. The material is therefore written as two PKCS#12 files in a
temporary directory that only the user of the process can read, and that is removed when the
process stops. The private key is on the disk for as long as the process runs.

**RocketMQ** — the broker is told to use TLS (`tls: true`), and the ACL is configured with the
credentials of the deployment:

```yaml
cdc:
  capture:
    mq:
      options:
        tls: true
        acl-access-key: AK
        acl-secret-key: SK
```

The hook of the ACL lives in the jar `rocketmq-acl`, which is **not a dependency** of the add-on
`cdc-mq-rocketmq` (the jar is not published for the version of the client that is used here). The
deployment that needs the ACL drops the jar into the `lib/` directory next to the application and
names the class of the hook with `acl-hook-class` (the default is
`org.apache.rocketmq.acl.common.AclClientRPCHook`). The hook is built out of that class with the
access key and the secret key, in the first of the three ways that fit:

1. a constructor with the two strings;
2. a constructor with a single argument whose type has a constructor with the two strings (that is
   how the hook of RocketMQ takes its `SessionCredentials`);
3. a constructor without arguments, followed by `setAccessKey` and `setSecretKey`.

Without the jar in `lib/` the capture fails with a message that says so, instead of connecting to the
broker without the credentials.

**The instance name of RocketMQ carries the pid of the process.** The broker keeps a registry of the
clients, and a client that shows up with the id of a client that is already there replaces it (the
old one is kicked). The id of a client is its address and its instance name, so two replicas of the
same job on the same host would fight over that entry of the registry. The pid is therefore part of
the instance name — the same convention the client of RocketMQ uses for its own default.

---

## HTTP control plane

Both applications run on [Solon](https://solon.dev) with the **Jetty** server
(`org.noear:solon-server-jetty`); the HTTP port is configured with `server.port`.

The port is bound **before** the applications open their first connection (to the source, to the
queue or to the destination). The kernel gives the ports of the connections to the processes that
make them, so a connection that is opened first could take the port that the server wants. An
application that cannot bind its port therefore stops without having read anything: the capture has
not read a single change and the sink has not taken a single message, so the next one starts from
the same position.

capture (default 8090):

| Endpoint                 | Description                                                                                                                |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------- |
| `GET /health`            | liveness probe                                                                                                             |
| `GET /ready`             | readiness probe: **200** when the capture can do its work, **503** when it cannot (the reason is in `reason`)              |
| `GET /status`            | the offset, the cumulative counters, the queue depth, `schema.mismatch`, `schema.blocked`, `publishFailures`, whether the publisher delivers (`publishing`), the last delivered offset (`lastOffset`) and the moment of the last delivery (`lastDeliveryAt`), the offset that is stored in the shared storage (`storedOffset`), `ha.role` (leader / standby), `ha.phase` (waiting / taking-over / capturing / fenced), `ha.storedEpoch`, `ha.roleSince`, `ha.lastElectionAt`, `ha.lastElectionError`, `ha.electionAttempts`, `spi.*` (the implementations on the classpath: `spi.offsetStores`, `spi.leaderElectors`, `spi.messageQueues`) |
| `POST /pause`            | pause publishing (queue full → the binlog thread blocks → the binlog piles up on the source database, **no data is lost**) |
| `POST /resume`           | resume publishing                                                                                                          |
| `POST /reload-schema`    | invalidate the whole table schema cache                                                                                    |
| `GET /schema?db=&table=` | view the table schema                                                                                                      |

sink (default 8091):

| Endpoint       | Description                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET /health`  | liveness probe                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `GET /ready`   | readiness probe: **200** when the sink can land what it polls, **503** when it cannot (the reason is in `reason`)                                                                                                                                                                                                                                                                                                                                                                                              |
| `GET /status`  | the subscribed topics, the poll/process/failure counters (plus `poisoned`, the messages that could not be decoded, `decodeFailures`, the batches that waited for an operator, `skipped`, the changes that could not be landed and were put aside, and `deadLetterFailures`, the writes to the dead letter that failed), the last message, the moment of the last landing (`lastLandedAt` — it tells an idle sink from a stuck one), the last poison message (`lastPoison`), the last change that was put aside (`lastSkipped`), the landing in use (`sink.type`), whether the landing is up (`landingReady`) and the reason it is not (`landingError`), and the implementations on the classpath (`spi.messageQueues`, `spi.sinks`)                                                                                                                                                            |
| `GET /offsets` | the progress of the consumer group: `committed` (the offsets of the partitions — Kafka goes through the AdminClient, the Redis Streams have no offset at all, so they return nothing instead of a number that only looks like one), `positions` (the position of the group per topic: the id of the last acknowledged entry for the Redis Streams, `partition:offset` for Kafka, `queueId:offset` for RocketMQ) and `pending` (the messages that were delivered but not acknowledged yet, the window that a crash would replay). The read waits at most 10s for the broker: when the broker does not answer, the endpoint answers with an empty map and an `error` field instead of hanging|
| `POST /pause`  | pause consuming (nothing is polled and no offset is committed while paused; the batch that has been polled but not processed is kept and is processed after the resume). **Pausing for longer than Kafka's `max.poll.interval.ms` (10 minutes) gets you kicked out of the consumer group and triggers a rebalance**, you rejoin after the resume and duplicate consumption may occur in the meantime (it does not affect correctness, only duplicates) |
| `POST /resume` | resume consuming                                                                                                                                                                                                                                                                                                                                                                                                                                       |

### The probes: the liveness and the readiness

`/health` is the **liveness** probe: it answers `200` as long as the process is alive. It says
nothing about the work — a process that cannot reach its source, cannot reach its destination or
is stuck in a retry answers `200` all the same.

`/ready` is the **readiness** probe: it answers `200` when the process can do the work it has to
do, and `503` when it cannot. The body says why:

```json
{
  "status": "DOWN",
  "service": "cdc-sink",
  "ready": false,
  "reason": "the landing is not up: the destination cannot be reached"
}
```

- **capture**: the capture is ready when the source is connected, the capture runs and the
  **publisher delivers** the changes to the queue. A capture that has not started at all is not
  ready (it captures nothing). A
  **standby** in the HA mode waits for the leader: that is what it is supposed to do, so it is
  **ready** (an orchestrator that restarts a standby would restart it for ever). It is not ready
  when its takeover keeps failing — the source does not answer, the offset storage is broken:
  three takeovers in a row that fail make it not ready, and the reason names the failure. The
  role of the replica is in the answer (`role`: `leader`, `standby` or `standalone`).
- **sink**: the sink is ready when its destination is reachable and it is not stuck. It is not
  ready while the destination cannot be reached (the sink waits for it and lands nothing), while
  it waits for an operator (a change that cannot be landed and the policy of the landing
  is `block`) and while a message cannot be decoded (the policy of the poison messages is
  `block`): the sink lands nothing then either.

The **publisher** of the capture is the thread that sends the changes to the queue. When it stops
for good — the write of the offset was refused (another replica has taken over), the offset
storage was reset, a message will never be delivered (the broker refused the record for good) —
it never delivers again: the capture reads the binlog and fills the queue, but nothing goes out.
The capture is **not ready** then, and the reason says what happened. It is visible in `/status`
as well (`publishing`).

The readiness answers **"can you work now?"** and nothing else: it does not tell how far behind
the process is.

---

## Known limitations

1. **Single-instance capture**: the binlog dump is one ordered stream on the server side and cannot
   be sharded — only one capture may read it at a time. Several replicas can be deployed for
   availability (leader election), but they do not increase the throughput.
2. **The GTID mode has not been validated in production yet**: the local MySQL has `gtid_mode=OFF`,
   so the first phase mainly uses file/pos; the `gtid-set` option is already reserved. The mode
   itself is verified by the end-to-end test of the matrix: the cells of the GTID mode run against
   a MySQL 8.0 with `gtid_mode=ON`, and they check the first start, the failover of the HA mode
   and the restart of the capture (the set of the offset storage is merged into the set of the
   configuration, so the capture resumes where the previous one stopped). No deployment runs it
   yet. The `gtid-set` of the configuration is the position
   of the **first** start: the set of the offset storage is merged into it on every start, so a
   restart continues where the capture stopped (see
   [Offset resumption](docs/operations.md#offset-resumption)).
3. The source has to send the **whole row**: with **`binlog_row_image=MINIMAL`** (the default of
   MySQL) the row of an UPDATE only contains "the changed columns + the primary key columns", not
   the whole row (the Debezium connector behaves the same way), and the value of a column that is
   not in the image of a row is **not known** — it is not NULL. The landing writes the row as it
   is (an upsert of the whole row), so the columns that are not in the image would be written as
   NULL and the values of the destination would be destroyed. The capture therefore does not
   publish such a row (it blocks on it, the offset does not move past it) and it does not start
   with such a source: `FULL` is **required** for the source (see
   [The row image of the source](docs/operations.md#the-row-image-of-the-source)). The image **before** the change
   is partial as well, so the identity of the row before it cannot always be computed: for a table
   **without a primary key** the key is the whole row, and a partial image does not carry the
   columns that did not change — such an update is appended (the landing logs a warning), the old
   row stays. A table **with** a primary key is not affected: the primary key is always in the
   image.
   With **`binlog_row_metadata=MINIMAL`** (the default) the binlog carries no column names at all:
   the capture cannot rebuild the schema of a position that lies before a DDL, so it blocks on the
   rows of that window until the source sends the names (see
   [Table schema guard](docs/operations.md#table-schema-guard)). `FULL` is recommended for the source.
4. **`caching_sha2_password` + no TLS**: the connector does its authentication through its own
   path, so the JDBC `allowPublicKeyRetrieval` has no effect on it. If the target database uses
   `caching_sha2_password` without TLS, you have to confirm that the RSA public key exchange works.
5. **The Redis Streams grow until they are trimmed**: the implementation does not delete the
   acknowledged entries, it only writes them (`XADD`). The `maxlen` option caps the length of a
   stream, and it is **0 by default: the streams are not trimmed at all**. The cap is not a
   retention: a deployment that needs one has to set `maxlen` to the length it wants to keep.
   The trimming is done by the producer, after the write, and it **never drops an entry that a
   consumer group has not read yet**: neither the ones that were delivered but not acknowledged
   (the pending list of the group), nor the ones that were never delivered. The bound of the
   trimming is the oldest entry that a group has not consumed, so a sink that is catching up
   **holds the stream above its cap** — the producer warns about it (the cap cannot be honored
   until the sink catches up) instead of dropping the messages it had not consumed yet. A stream
   that has **no consumer group** — a new topic that the sink has not discovered yet, a sink
   that is stopped, or a group that was deleted — is **not trimmed at all**: nobody has read its
   entries, so all of them are still to be read, and the trimming waits for a group. The check
   of the consumer groups and the trimming are **one atomic operation** (a Lua script of Redis),
   so a consumer group that appears at the same moment as the trimming — a sink that starts, a
   group that reads from the first entry — does not lose the entries that it has to read: the
   trimming is skipped and it waits for the next batch. The
   producer watches the length of the streams (`XLEN`) and warns when they reach 80 % of the cap,
   and it shouts when they are over it. The other bound is `maxlen-age-seconds` (the retention by
   age, `XTRIM ... MINID`, Redis 6.2 or newer): it drops the entries of a window that is old
   enough, and only the ones that every group has read. It is **0 by default too** (the entries
   are kept for ever), because a stream that grows until Redis runs out of memory fails
   **loudly** (`XADD` is refused), while a stream that is trimmed too early loses messages
   **silently**. Set one of the two according to what the deployment can afford.
   An entry whose content was trimmed before it could be read (a stream that was trimmed by
   something else, or a group that was created after the entry was written) is not lost
   silently: the consumer acknowledges it, reports it as a loss, and the sink writes it to the
   dead letter; the partition moves on instead of being stuck for ever.
   The registry of the topics (`cdc:topics`) is a sorted set whose score is the time of the last
   message of the topic; the topics that have not been published for `registry-ttl-seconds`
   (seven days by default) are dropped from it, and a subscription that only followed the pattern
   is dropped with them. The subscription is only dropped when the stream of the topic holds
   nothing that has to be read any more: neither an entry that was delivered but not acknowledged
   (the pending list of the group), nor an entry that was never delivered at all (the end of the
   stream is ahead of the last id the group delivered). A subscription that is dropped too early
   leaves the messages of the backlog in the stream for ever, and they are never read.
6. **The configuration keys of Solon are NOT prefixed with `solon.`**: the HTTP port is
   `server.port`, not `solon.server.port` (writing it wrong is silently ignored and the port falls
   back to 8080).
7. **You must run `./mvnw clean package`**: the shade plugin replaces the jar in the target directory
   with the fat jar in place, so packaging without clean would fatten the previous fat jar once
   more — the leftover old classes shadow the same-named classes of the new dependencies, which
   shows up as "I changed the code but the behaviour did not change".
8. **The failover of the ZooKeeper election is slower than the one of the JDBC backend**: the
   ephemeral node of the dead leader only disappears when its session expires, so the takeover takes
   `session-timeout-ms` (10s by default) — about 10-12s against about 1s for the named lock of
   MySQL. The correctness is not affected (the epoch fencing still holds), the downtime is. The same
   session timeout bounds the window in which a leader whose connection to the ensemble broke may
   still deliver (see
   [the state of the connection to the backend](docs/high-availability.md#the-state-of-the-connection-to-the-backend)).
9. **The backends of the HA mode are not in the fat jar**: the capture jar ships the file offset
   storage and no election, so `offset-store=jdbc` / `ha.elector=jdbc` only work when
   `cdc-ha-jdbc.jar` is in the `lib/` directory next to the jar (and the launcher is used to put it
   on the classpath). Without it the capture refuses to start and lists the types it does know,
   instead of capturing alone.
10. **No implementation of the message queue is in the fat jar**: `mq.type=kafka` / `redis` /
    `rocketmq` only work when `cdc-mq-kafka.jar` / `cdc-mq-redis.jar` / `cdc-mq-rocketmq.jar` is in
    the `lib/` directory next to the jar. Every one of them bundles its client, so it is the only
    file that has to be mounted. Without one of them the capture and the sink refuse to start and
    name the jars they know.
11. **The JSON is Jackson's, fastjson is not used**: the 1.x line of fastjson is banned by the build
    (the maven enforcer refuses the dependency, it came in with the RocketMQ client), because it is
    the line with the autoType deserialization history. The RocketMQ client of the add-on jar uses
    fastjson2 (the rewrite) for the codec of its own header — that one lives inside the add-on jar
    only and neither the capture nor the sink reaches it.
12. **The ACL of RocketMQ needs a jar of its own**: `rocketmq-acl` is not published for the version
    of the client that is used here, so it is not a dependency of the add-on. A deployment that uses
    the ACL of the broker drops the jar into the `lib/` directory (the same place as the add-on
    itself) and names the class of the hook with `acl-hook-class`.
13. **The private key of the client of ZooKeeper is on the disk**: every other implementation keeps
    the key material in the heap, but the client of ZooKeeper only accepts a keystore and a
    truststore as **files** (it knows nothing about an `SSLContext`). The backend therefore writes
    them as two PKCS#12 files in a temporary directory that only the user of the process can read,
    and that is removed when the process stops — but the private key is on the disk for as long as
    the process runs.
14. **The landings are not in the fat jar either**: `sink.type=jdbc` / `postgresql` / `es` only
    work when `cdc-sink-jdbc.jar` / `cdc-sink-postgresql.jar` / `cdc-sink-es.jar` is in the `lib/`
    directory next to the jar of the sink (the same rule as the backends of the HA mode and the
    implementations of the message queue).
15. **A table of the source without a primary key has no conflict target**: the key of such a
    message is the encoded values of the row (see [the key](docs/wire-format.md#key)), so the landing writes it into the technical
    column `__cdc_key`. The consequence is that the identity of such a row is the whole row: an
    update that changes any column changes the identity, so the landing deletes the row of the old
    identity and writes the new one. A table that has a primary key is the supported case — with
    it, an update that does not change the primary key replaces the row in place.
16. **A primary key that changes in an UPDATE is replaced, not duplicated**: the capture publishes
    the image **before** the update as well (see
    [the image before an update](docs/wire-format.md#the-image-before-an-update)), so the landing deletes the row of
    the old primary key and writes the new one (the Elasticsearch landing deletes the document of
    the old id). The old identity is not known when the source sends a **partial image**
    (`binlog_row_image=MINIMAL`) of a table without a primary key: the change is then **appended**
    and the landing logs a warning once per table. A capture that builds **no key**
    (`--cdc.capture.mysql.key-strategy=NONE`) publishes no `before_key`: the landing then takes the
    old identity out of the image before the change itself (the primary key of the row in the JDBC
    landing, the content of the row in the Elasticsearch landing).
17. **The translation of the DDL of MySQL into PostgreSQL has edges**: the foreign keys are dropped
    (the table they point at may not exist yet), the `ON UPDATE CURRENT_TIMESTAMP` is dropped (it
    would need a trigger) but the default it implies (`CURRENT_TIMESTAMP`) is kept, so that the
    rows of the two databases are the same, the table options (`ENGINE=`, `CHARSET=`, `COLLATE=`,
    `ROW_FORMAT=`) are dropped, and the `FULLTEXT` and `SPATIAL` keys are dropped. What PostgreSQL
    does not know is dropped as well: the position of a column (`AFTER`, `FIRST`), the storage of a
    column (`COLUMN_FORMAT`, `STORAGE`) and the reference of a foreign key of a column. The
    defaults are translated: a bit literal (`b'0'`) becomes `false`, `true` or the number it
    stands for, and a string that MySQL writes with double quotes (`DEFAULT "0"`) becomes a string
    of PostgreSQL. A statement
    that cannot be translated is **refused** (it is not applied as it is, because the syntax of
    MySQL is not the syntax of PostgreSQL) and it is handled by the `ddl-policy` (`fail` by
    default): a failure that is permanent, so the policy of the landing decides what happens to it
    (it waits for an operator, or it goes to the dead letter).
18. **A message without the `cdc.schema` header falls back to the inference**: the landing of such
    a message has no schema, so it cannot build the table of the destination out of it — the table
    has to exist already, and the types of the columns are the ones of the destination. The header
    is published by the capture of this project, so this only concerns the messages of an older
    capture.
19. **The types of the columns of an index of Elasticsearch are not modified**: the mapping is sent
    with the creation of the index, and the columns that the source gains later are added to it
    (the same rule as the JDBC landing, which only adds the columns that are missing). A column
    that changes its type in the source therefore does not change its type in the index. The
    mapping that an index has is the contract of the values: a value that the field cannot carry
    (a decimal whose scaled value does not fit in the number of the cluster, a number that does
    not fit in a `long`) is refused instead of being written with a loss.
20. **A message that cannot be decoded is skipped by default**: the sink does not block the
    partition on it (it would retry it for ever), it logs it, counts it and writes it to the dead
    letter (`./data/dead-letter` by default). The change of that message is therefore **lost**
    unless it is replayed by hand from the dead letter. With `cdc.sink.poison-policy=block` the
    partition waits for an operator instead (nothing is lost, but the sink does not move on
    either). A message of this kind is usually a message of another protocol or of a capture of a
    very different version.
21. **A change that cannot be landed waits for an operator by default**: the sink retries the
    batch in place, because the failure may be transient (the destination is down) and the data
    must not be lost. A failure that is permanent (a value that is too long for the column, a
    constraint that is broken) therefore blocks the partition until an operator intervenes — with
    `cdc.sink.landing-policy=skip` the change goes to the dead letter instead, the rest of the
    batch is landed and the offset moves on. Only a landing that tells a permanent failure from a
    transient one can do that; the JDBC landing does (it writes the rows one by one, each of them
    in a savepoint, to find the row that does not fit the destination).
22. **The candidate values of an ENUM or of a SET are decoded by the connector, not by the
    capture**: they come from the `COLUMN_TYPE` of `information_schema.columns`, and the connector
    reads them with the charset of its connection (UTF-8). A column of `gbk` whose ENUM carries
    Chinese labels therefore publishes the labels mangled, even though the **values** of that
    column are decoded with the charset of the column. The value itself (the index of the ENUM)
    is fine: only the labels are affected.
23. **The check of the options of a landing is optional**: `SinkProvider.validate` is a default
    method that checks nothing, so a landing of a third-party jar that does not implement it is
    only refused when it is created — the sink stops then, with the reason in `landingError`,
    instead of before the consumption starts. The sink never stays up and consumes nothing in
    that case either. The built-in landings (the log, the JDBC, the PostgreSQL and the
    Elasticsearch one) implement it.
24. **A JSON column that the source writes as a difference is turned back into a document**: with
    `binlog_row_value_options=PARTIAL_JSON` (MySQL 8.0.21 and newer) the server writes an UPDATE
    as the "partial" event of the binlog (the type 39), and a JSON column of it can carry the
    **difference** between the old and the new document instead of the document itself. The
    capture reads that event and applies the difference to the document of the image before the
    change, so the row is published with the document of the source (the downstream still gets the
    base64 of the binary JSON of MySQL, as it does for a document that the source writes in full).
    The document that comes out of the capture has the **content** of the document of the source,
    but not always its bytes: MySQL patches its own buffer in place when it writes a document, so
    the bytes of the source can carry the leftovers of a member that was removed. A difference
    that does not fit the document it applies to is refused: the capture blocks on the row (the
    offset does not move past it, the row is not lost) and says so in its log. With
    `cdc.capture.mysql.partial-json=reject` such a row is refused on purpose, even when it could
    be decoded. A JSON column that did not change (the difference is empty) is decoded too: the
    document of the image before the change is the document of the image after it. The option of
    the source is off by default (its value is empty), and `SET GLOBAL binlog_row_value_options=''`
    makes the server write the documents in full (the option takes the single value
    `PARTIAL_JSON`). The capture reads the option of the source when it starts and says in its log
    whether the differences are decoded.
25. **A source that compresses its transactions cannot be read**: with
    `binlog_transaction_compression=ON` (MySQL 8.0.20 and newer) the server writes a whole
    transaction as one event of the binlog (the type 40), and the rows of the transaction are
    inside it. The capture cannot decode them, so it does not start: the mode is read from the
    source when the capture starts and the reason is in its log. If the option is turned on while
    the capture runs, the capture is blocked on that transaction (the offset does not move past it,
    the transaction is not lost) and says so. The option is off by default, and
    `SET GLOBAL binlog_transaction_compression=OFF` makes the server write the transactions in
    full.
26. **A message of RocketMQ has to fit into 4 MB**: the client of RocketMQ checks the size of the
    message itself (its own `maxMessageSize` is 4 MB) and the broker has a limit of the same
    default (`maxMessageSize` of `broker.conf`). A message that is bigger is refused for good
    (`MESSAGE_ILLEGAL`), and it is refused before the broker ever sees it. The delivery therefore
    **stops** instead of retrying the batch for ever: the offset of the capture does not move past
    the batch (nothing is lost — the batch is replayed once the problem is repaired) and the log
    names the topic and the key of the message that was refused. A row of the source that does not
    fit into the limit therefore stops the capture until it is split or until the limits of the
    broker are raised.
