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
[High availability](#high-availability-leader-election)).
**sink scales freely**: several replicas share one consumer group and work in parallel per topic
partition; the concurrency ceiling = the number of partitions.
**the offset storage, the leader election and the message queue are Java SPI implementations**: they
are **add-on jars** — the capture ships with none of them, and dropping `cdc-ha-jdbc` /
`cdc-ha-zookeeper` / `cdc-ha-redis` (or one of your own) into the `lib/` directory turns the HA mode
on, without touching the capture (see [Extension points](#extension-points-java-spi)).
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
of them (see [The matrix of the combinations](#the-matrix-of-the-combinations)).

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
decides which one** — see [High availability](#high-availability-leader-election).

**The capture does not depend on any backend**: the fat jar ships the file offset storage and no
election, so the default deployment has **no HA** at all. The backends are put into the `lib/`
directory next to the jar (see [High availability](#high-availability-leader-election)), and the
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
[Extension points](#extension-points-java-spi).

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
> that lies before a DDL (see [Table schema guard](#table-schema-guard)). The types of the columns
> the source still knows come from the JDBC, so the SELECT privilege is needed either way; a
> column that the source dropped after the position has no type in the JDBC any more, and the
> binlog carries its own.

> **The source has to send the whole row**: with `binlog_row_image=FULL` every column of a row is
> in the image of the row. With `MINIMAL` (the default of MySQL) the columns that did not change
> are not there, and their value is **not known** — it is not NULL: the landing would write them
> as NULL and destroy the values of the destination. The capture does not publish such a row and
> does not start with such a source (see
> [The row image of the source](#the-row-image-of-the-source)).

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
(see [High availability](#high-availability-leader-election)).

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
[the landings of the sink](#the-landings-of-the-sink).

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
[The first start: the snapshot of the source](#the-first-start-the-snapshot-of-the-source).

---

## Wire format contract

### Topic

```bash
flink.<db>.<table>            env=PROD
flink.test.<db>.<table>      env=TEST
flink.<db>.ddl               a DDL that names no table (CREATE/DROP DATABASE, CREATE VIEW, ...)
```

The topic space is the same for every implementation. A broker that does not accept dots in the
name of a topic (RocketMQ) maps it to a physical name — `flink.<db>.<table>` becomes
`flink-<db>-<table>` — and maps it back when it consumes, so the contract of the topic does not
change. The mapping is injective: a table whose name holds the separator of the broker gets a
physical name of its own (`flink.demo.t-order` becomes `flink-demo-t%Sorder`), so that two
tables of the source never share a topic.

### Body

```bash
{"op":2,"row":{"id":1,"order_no":"A001","amount":999.0001,"qty":9,"__cdc_f_ts":1700000000000}}
```

- `op` is a JSON number: `0=INSERT` `1=UPDATE_BEFORE` `2=UPDATE_AFTER` `3=DELETE` `4=DDL`.
- **An UPDATE only emits `op=2`, never `op=1`** (emitting one extra record would double the
  downstream upsert).
- The key order of `row` = the column order of the table, and `__cdc_f_ts` is **last** (materialization
  time, epoch millis). It has a technical name, so that it never takes the place of a column of the
  source: **a column of the source that is named `f_ts` keeps its value**.
- NULL columns in `row` **keep their key** (`"col":null`), they are not omitted.
- DECIMAL is an exact decimal and **never uses scientific notation** (`12345.6789` rather than
  `1.23456789E+4`).
- An UPDATE carries **the image of the row before the change** as well, in `before` and
  `before_key` (see [The image before an update](#the-image-before-an-update)).

### The image before an update

An UPDATE publishes the image **after** the change (`row`), and the image **before** it
(`before`):

```bash
{"op":2,"row":{"id":2,"name":"second","__cdc_f_ts":1700000000000},
 "before":{"id":1,"name":"first"},"before_key":"v2:i1:1"}
```

- `before` is the image of the row before the change, in the same rendering rules as `row` (it
  carries no `__cdc_f_ts`: it is the state of a row, not a row of its own);
- `before_key` is the key of that image (the same rule as the key of the message: the values of
  the primary key, or of the whole row when the table has no primary key — see
  [the key](#key)).

They answer the one question the after image cannot: **which row does this update replace?** A row
whose identity changed (its primary key changed) cannot be landed with an upsert alone — the
landing would write the new row next to the old one and the old row would stay for ever. With the
image before the change the landing removes the row of the old identity and writes the new one.

**A column that is not in `before` is not a column whose value is NULL**: it is a column whose
value is not known (the source sent a partial image, `binlog_row_image=MINIMAL`). The same holds
for `before_key`: it is absent when the identity of the row before the change cannot be computed.

The image **after** the change, on the other hand, always carries every column of the row: a row
that does not carry the whole image of the row is **not published at all** (the landing would write
the columns that are not in the image as NULL and overwrite the values of the destination — see
[The row image of the source](#the-row-image-of-the-source)).

The other changes (an INSERT, a DELETE, a DDL) carry no `before` and no `before_key`.

### Key

= the identity of the row: the values of the primary key of the row (or the whole row when the
table has no primary key), encoded so that **two different rows never have the same key**
(`--cdc.capture.mysql.key-strategy=PK|ALL|NONE`).

The encoding of this version (`v2`) writes every value with its type and its length:

```text
key  := "v2:" part*
part := type length ":" text
```

`type` is one letter (`n` = NULL, `s` = text, `i` = an integer, `d` = an exact decimal,
`f` = a floating point number, `b` = a boolean), `length` is the number of the bytes of `text`
and `text` is the value itself. The key of the row `id=1001, order_date=2024-01-15` of a table
whose primary key is made of those two columns is `v2:i4:1001s10:2024-01-15`.

**Why not a plain join of the values**: a join with a separator (`1001|2024-01-15`) cannot tell the
row `("x|y", "z")` from the row `("x", "y|z")` — the two rows would have the same key, and the
landing would write one of them over the other (the Elasticsearch landing gives both rows the same
id of document). A NULL and an empty text are the same thing in such a join as well. The length
prefix takes the ambiguity away: the reader knows where the next value starts.

The key is **bounded**: the id of a document of Elasticsearch is at most 512 bytes, and the
technical key column of a JDBC table is a `VARCHAR(512)`. A key that does not fit takes the place
of the digest of its encoding (`v2:h64:<sha-256>`), which is unambiguous as well.

The key decides the partition assignment: **rows with the same primary key always land in the same
partition**, so a single-row change never gets reordered.

The key of an UPDATE is the key of the row **after** the change; the key of the row before it is
`before_key` (see [The image before an update](#the-image-before-an-update)).

A capture that builds **no key** (`--cdc.capture.mysql.key-strategy=NONE`) publishes no key at all
(and no `before_key`): the rows of that capture have no identity of their own, so the landing has
to find the row that a change replaces in the image before the change. The
[Elasticsearch landing](#the-elasticsearch-landing-cdc-sink-es-type-es) does it with the content of
the row.

#### The migration of the keys

The keys of the versions before `v2` were the values of the primary key joined with a `|`. They
were ambiguous, and the format changed: **the identity of a row in the destination changed**.

- A **JDBC table with a primary key** is not affected: the conflict target of the upsert is the
  primary key, not the key of the message.
- A **JDBC table without a primary key** is affected: the identity of the row is the technical
  column `__cdc_key`, which holds the key of the message. The rows that were landed before the
  upgrade keep the old key: the destination has to be landed again (out of a snapshot of the
  source).
- An **Elasticsearch index** is affected: the id of the document is the key of the message. The
  documents of the rows that were landed before the upgrade keep the old id: they have to be
  landed again as well.

### Headers

The body carries **only the values of a row**, so everything that surrounds them is put into the
headers (a consumer that only reads the value is completely unaffected):

| header       | content                                                                                                   |
| ------------ | --------------------------------------------------------------------------------------------------------- |
| `cdc.db`     | the database name                                                                                         |
| `cdc.table`  | the table name                                                                                            |
| `cdc.op`     | the ASCII number `"0"`~`"4"`                                                                              |
| `cdc.offset` | the JSON string `{"file":"binlog.000004","position":25969,"eventTs":1796098345000}`                       |
| `cdc.gtid`   | the current GTID (an empty string when GTID is disabled)                                                  |
| `cdc.ts`     | the binlog event timestamp (epoch millis) — this is not the same thing as the materialization time `__cdc_f_ts` |
| `cdc.ddl`    | the raw DDL text (DDL records only)                                                                       |
| `cdc.schema` | the schema of the table (the columns and the primary key)                                                 |

### The schema of the table

The body carries **the values of a row and nothing else**: a value alone cannot tell a date from
a text, and it does not say which column is the primary key. A landing that writes into a database
needs both, so the capture publishes the **schema of the table** in the `cdc.schema` header — the
body stays byte for byte the same, and a consumer that ignores the headers is not affected.

```json
{"columns":[{"name":"id","type":"BIGINT","nullable":false,"primaryKey":true,"unsigned":true},
            {"name":"amount","type":"DECIMAL","precision":18,"scale":4,"nullable":false},
            {"name":"created_at","type":"DATETIME","fsp":3,"nullable":true}],
 "primaryKeys":["id"]}
```

- `type` is the **normalized family** of the type of MySQL: `TINYINT SMALLINT INT BIGINT DECIMAL
  FLOAT DOUBLE CHAR VARCHAR TEXT BLOB DATE DATETIME TIME YEAR JSON ENUM SET BIT GEOMETRY UNKNOWN`;
- `length` (the characters of a text, the bytes of a binary), `precision` and `scale` (of a
  decimal), `fsp` (the fractional seconds of a temporal) are only there when the type has them;
- `nullable`, `primaryKey` and `unsigned` are the flags of the column;
- `primaryKeys` are the columns of the primary key, in the order of the key.

The header is **not** on the DDL records (a DDL carries its own statement). A message that comes
from an older capture has no such header: the landing falls back to inferring the schema from the
values (see [the landings of the sink](#the-landings-of-the-sink)).

### Value rendering rules

| MySQL type                           | JSON                                                                                            |
| ------------------------------------ | ----------------------------------------------------------------------------------------------- |
| INT / SMALLINT / TINYINT / MEDIUMINT | number                                                                                          |
| BIGINT                               | number; UNSIGNED is reinterpreted as unsigned (the connector decodes it signed, the capture turns it back) |
| FLOAT / DOUBLE                       | number                                                                                          |
| DECIMAL / NUMERIC                    | **exact decimal**, scientific notation is forbidden                                             |
| DATE                                 | `"yyyy-MM-dd"`                                                                                  |
| DATETIME / TIMESTAMP                 | `"yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"` (3 fractional digits when fsp=0)                            |
| TIME                                 | `"HH:mm:ss.SSSSSSZ"` (a TIME can be negative or >24h, it is rendered from the raw millis)       |
| YEAR                                 | number                                                                                          |
| CHAR/VARCHAR/TEXT/ENUM/SET           | string                                                                                          |
| BINARY/VARBINARY/BLOB/JSON/GEOMETRY/BIT | **base64 string**                                                                             |
| VECTOR (MySQL 9)                     | **base64 string** (the bytes of the floats of the vector)                                       |
| NULL                                 | `null` (the key is kept)                                                                        |

**A JSON column.** The capture publishes a JSON column as the base64 of the **binary JSON** of
MySQL (the format that MySQL stores a JSON column in: the bytes that MySQL itself would write). A
landing that needs a document reads those bytes and decodes them: a `JSONB` of PostgreSQL and an
object of Elasticsearch hold the document of the source. The text of the document is the one that
`CAST(column AS CHAR)` gives in MySQL.

**A date that is not a date of the calendar.** MySQL accepts a date that the calendar does not know
(the 30th of February for instance) when the `sql_mode` of the session holds `ALLOW_INVALID_DATES`,
and it writes that value in the binlog. The capture does not stop on it — it would stop on that row
for ever: the value is published as its text, with the rules of the table above, so that the
destination decides what to do with it. A MySQL that allows the invalid dates takes it, a
PostgreSQL that has none refuses it, and the policy of the landing applies.

**The charset of a column.** The bytes of a text column are the bytes of the charset of that
column: a column of `gbk` holds the Chinese text in GBK, and decoding those bytes as UTF-8
replaces every byte that is not valid UTF-8 with U+FFFD — the text is lost, and nothing says so.
The capture therefore decodes **each text column with the charset that column really has** (the
charset is read from `information_schema.columns` of the source, and the collation id of the binlog
gives it back for a column that the source dropped after the position). The text that is published
is always UTF-8, and the columns of the destination are UTF-8 too: the charset is converted, the
text is not. The capture says so for every column that is not UTF-8:

```
the text of the column demo.t_order.txt is in gbk: it is decoded with that charset and it lands
in the destination as UTF-8
```

A charset that the JVM does not know (the obsolete ones: `armscii8`, `dec8`, `hp8`, `keybcs2`,
`swe7`, `geostd8`) is decoded as UTF-8, and the capture warns that the text of such a column may
be mangled.

**The value of an ENUM or of a SET.** The binlog holds an index (an ENUM) or a bit mask (a SET), so
the capture translates it back into the text of the candidate value, read from the source. The text
is the one of the source, spaces included: MySQL keeps the leading space of a candidate value
(`ENUM(' new ')` holds the value `" new"`), so the published value is `" new"` and not `"new"`. A
destination that holds another text holds another value than the source.

**The VECTOR type of MySQL 9.** A column of that type holds a vector of floats, and the server
keeps it as the bytes of those floats (a float32 in the little endian order, one after the other):
a `VECTOR(3)` whose value is `[1,2,3]` holds the six bytes `0000803F 00000040 00004040`. The
connector does not know that type — it reports it as a binary of an unknown name — and a capture
that does not know it either would publish a value nobody can read back: the type of the column
would fall back to `UNKNOWN`, and a landing would write it in a text column and mangle it. The
capture therefore carries a vector like a binary value: the **base64 of the bytes of the source**,
byte for byte, and the schema of the column says the family is `BLOB`. A landing that keeps the
binary family writes the bytes as they are — a `blob` in the generic JDBC landing, a `binary`
field in Elasticsearch. The vector is not decoded into a list of numbers: the contract of the
messages is the bytes of the source, and the destination that wants the floats decodes them
itself.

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
| `cdc.capture.mq.options.*`                              | —                        | the options of the implementation, they depend on the implementation (see [Extension points](#extension-points-java-spi))                                                  |
| `cdc.capture.queue-size`                                | `8192`                   | the bounded queue between the binlog thread and the publishing thread (unit: transaction batches)                                                                        |
| `cdc.capture.progress-log-interval-ms`                  | `60000`                  | how often the progress line is written to the log (ms), `0` switches it off                                                                                             |
| `cdc.capture.offset-persist`                            | `true`                   | whether the offset is persisted                                                                                                                                          |
| `cdc.capture.offset-store`                              | `file`                   | the implementation of the offset storage: `file` (local file, single instance, the only built-in one), `jdbc` (a table of a JDBC database), `zookeeper` (a znode) or `redis` (a hash); the last three are **required by the HA mode** and need their add-on jar in `lib/`; any other Java SPI implementation works too |
| `cdc.capture.stream-id`                                 | empty                    | the identity of the stream: the name under which the offset is stored and the lock of the election is taken; empty means `<host>:<port>` of the source — the address of the source is a bad identity (it changes when the source moves, and two tasks of one source share it), so the identity is written down; changing it means another stream (another offset, another lock) |
| `cdc.capture.offset-missing-policy`                     | `latest`                 | what the capture does when the offset storage holds **no** offset for this stream: `latest` (the default, the capture starts at the current position of the source, the increments of the window are lost) or `fail` (the capture refuses to start and says that the offset of the stream is missing: it has to be restored, or the stream has to be renamed) |
| `cdc.capture.offset-corrupt-policy`                     | `fail`                   | what the capture does when the offset storage holds an offset that cannot be read: `fail` (the default, the capture refuses to start), `earliest` (the capture starts at the oldest binlog file of the source, everything is replayed) or `latest` (the capture starts at the current position of the source, the increments of the window are lost); **the file storage only**, a shared storage that cannot be read always stops the capture |
| `cdc.capture.purged-binlog-policy`                      | `fail`                   | what the capture does when the binlog file of its start position is not on the source any more (the source purged it): `fail` (the default, the capture refuses to start and says that the window has to be loaded again), `earliest` (the capture starts at the oldest binlog file of the source) or `latest` (the capture starts at the current position of the source); the increments of the window are **lost** in the two last cases; **the file/pos mode only** |
| `cdc.capture.offset-options.*`                          | —                        | the options of the offset storage, they depend on the implementation (see [Extension points](#extension-points-java-spi))                                                   |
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
| `cdc.sink.mq.options.*`         | —                | the options of the implementation, they depend on the implementation (see [Extension points](#extension-points-java-spi)) |
| `cdc.sink.sink.type`            | `log`            | the implementation of the landing: `log` (the changes are written to the log, the only built-in one) or any other implementation of the Java SPI (`jdbc`, `postgresql`, `es`, ...); the ones that are not built in are add-on jars in `lib/` |
| `cdc.sink.sink.options.*`       | —                | the options of the landing, they depend on the implementation (see [Extension points](#extension-points-java-spi)) |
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
[the options of an implementation](#the-options-of-an-implementation)), so the TLS of the transport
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

## High availability (leader election)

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

### When the HA mode is on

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

### The identity of the stream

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

### The JDBC backend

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

### The lease of the leadership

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

### The shared offset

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

### The fencing token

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

### The ZooKeeper alternative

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
[the security of the connection](#security-of-the-connection-tls-and-acl).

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

### The Redis alternative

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

### The change of the lock is told at once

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

### The state of the connection to the backend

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

### The configuration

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
[the probes](#the-probes-the-liveness-and-the-readiness)).

### What the HA mode guarantees (and what it does not)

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

### The end-to-end verification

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

### The cluster of the capture (three replicas, the split brain)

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

### The chaos test (the continuous integration)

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

#### The high availability of the sink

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

### The faults of the source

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

---

## Extension points (Java SPI)

The offset storage, the leader election, the message queue and the landing of the sink are
**not** hard-wired: all of them are discovered with the standard Java SPI
(`java.util.ServiceLoader`). A new implementation is a jar on the classpath — the capture and the
sink themselves are not changed.

```text
  META-INF/services/com.dyrnq.cdc.spi.offset.OffsetStoreProvider
      → com.dyrnq.cdc.capture.offset.FileOffsetStoreProvider          (in the capture jar)
      → com.dyrnq.cdc.ha.jdbc.offset.JdbcOffsetStoreProvider         (in cdc-ha-jdbc.jar)
      → com.dyrnq.cdc.ha.zookeeper.offset.ZkOffsetStoreProvider      (in cdc-ha-zookeeper.jar)
      → com.dyrnq.cdc.ha.redis.offset.RedisOffsetStoreProvider      (in cdc-ha-redis.jar)
      → com.example.etcd.EtcdOffsetStoreProvider                    (a third-party jar)

  META-INF/services/com.dyrnq.cdc.spi.ha.LeaderElectorProvider
      → com.dyrnq.cdc.ha.jdbc.election.JdbcLeaderElectorProvider     (in cdc-ha-jdbc.jar)
      → com.dyrnq.cdc.ha.zookeeper.election.ZkLeaderElectorProvider (in cdc-ha-zookeeper.jar)
      → com.dyrnq.cdc.ha.redis.election.RedisLeaderElectorProvider  (in cdc-ha-redis.jar)
      → com.example.pulsar.PulsarLeaderElectorProvider              (a third-party jar)

  META-INF/services/com.dyrnq.cdc.spi.mq.MqProvider
      → com.dyrnq.cdc.mq.kafka.KafkaMqProvider                     (in cdc-mq-kafka.jar)
      → com.dyrnq.cdc.mq.redis.RedisMqProvider                     (in cdc-mq-redis.jar)
      → com.dyrnq.cdc.mq.rocketmq.RocketMqProvider                  (in cdc-mq-rocketmq.jar)
      → com.example.pulsar.PulsarMqProvider                         (a third-party jar)

  META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider
      → com.dyrnq.cdc.sink.log.LogSinkProvider                     (in the sink jar)
      → com.dyrnq.cdc.sink.jdbc.JdbcSinkProvider                  (in cdc-sink-jdbc.jar)
      → com.dyrnq.cdc.sink.postgresql.PostgresSinkProvider        (in cdc-sink-postgresql.jar)
      → com.dyrnq.cdc.sink.es.EsSinkProvider                      (in cdc-sink-es.jar)
      → com.example.iceberg.IcebergSinkProvider                   (a third-party jar)
```

The capture jar ships the file offset storage and **no election**; the backends are separate jars
that are put into the `lib/` directory next to it. Every jar contributes its own entry to the
service file, so the `ServiceLoader` sees all of them — the service files do not have to be merged
by hand (the shade plugin only merges them *within* one fat jar).

### The four contracts

| SPI                | Interface                                                                          | What an implementation has to do                                                                   |
| ------------------ | ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| offset storage     | `OffsetStore` (`load` / `save` / `beginTerm` / `beginTerm(lock)` / `type` / `shared`) | keep the offset; a **shared** one bumps a fencing token and rejects the write of a replaced leader |
| leader election    | `LeaderElector` (`tryAcquire` / `verify` / `isLeader` / `release` / `lock`)        | hand out the leadership to **at most one** process and release it automatically when the holder dies; `addListener` is optional and tells the capture when the state of the lock changes; `addConnectionListener` is optional and tells the capture when the connection to the backend breaks or when its session is gone |
| message queue      | `MqProducer` / `MqConsumer` (`send` / `poll` / `commit` / `subscribe` / ...)        | carry the messages of the CDC topic space: the topic, the key, the headers and the body               |
| landing            | `SinkWriter` (`write` / `flush` / `close`)                                          | land the changes in the destination (a database, an index, a lake table)                             |

The first two are created by a provider (`OffsetStoreProvider` / `LeaderElectorProvider`), the
message queue by `MqProvider`, which creates **both** ends of a queue — the producer (used by the
capture) and the consumer (used by the sink) — and the landing by `SinkProvider`. The provider is
stateless, the objects it creates are not.

The producer of a message queue tells the capture when a message will **never** be delivered
(`UndeliverableMessageException`, with the message it is about): the capture stops the delivery
instead of retrying the batch for ever — the offset does not move past the batch, so nothing is
lost, and the operator is told which record it is about. A producer that cannot tell the two apart
retries everything, like it always did.

The context of an implementation carries what is not implementation specific: the identity of the
stream (`sourceId`, the name of `cdc.capture.stream-id`), the connection to the source MySQL and the
**options** of the implementation.
For the message queue the context carries the environment (`PROD` / `TEST`, it decides the topic
naming), the consumer group, the subscribed topics or the topic pattern and the options. For the
landing it carries the consumer group, the subscribed topics or the topic pattern and the options.

### The landing of the sink

The sink polls a batch of messages and hands it over to the writer **in one call**
(`write(List<SinkRecord>)`), in the order of the binlog. The offset of the consumer is committed
only after that call returned without an error, so:

- **at-least-once**: a crash between "landed" and "committed" replays the batch — an
  implementation has to be **idempotent** (an upsert by the primary key is the natural way);
- **a failure is a failure of the whole batch**: the sink retries the same batch in place (with a
  backoff) and does not commit the offset, so a part of a batch that was landed before the failure
  is seen twice;
- **a DDL is a change like any other one** (`SinkRecord.isDdl()`, the statement is in
  `SinkRecord.ddl()`): an implementation that keeps the schema of the destination in sync applies
  it, one that only stores rows ignores it.

A change (`SinkRecord`) carries the topic, the key (the encoded values of the primary key, see
[the key](#key)), the type of the change, the names of the source database and table, the statement of a DDL,
the timestamp of the binlog event, the row itself and **the schema of the table** (the `cdc.schema`
header, `null` when the message comes from a capture that does not publish it).
**The database and the table come from the headers** (`cdc.db` / `cdc.table`), not from the topic:
the topic is in the CDC topic space (`flink.<db>.<table>`), and an implementation that maps the
topics to something else (a physical table, a schema, an index) needs the real names.

An UPDATE carries **the image of the row before the change** as well (`before()` and
`beforeKey()`): it tells which row the change replaces, so that a row whose identity changed is
removed instead of being duplicated in the destination. A column that is not in `before()` is a
column whose value is not known, not a column whose value is NULL.

The built-in landing is `log`: it writes every change to the log and nothing else.

```text
[SINK] topic=flink.demo.t_order op=insert db=demo table=t_order key=v2:i1:42 ts=1700000000000 row={"id":42,"order_no":"A001"}
```

An update that changed the identity of its row carries the key of the row it replaces
(`before_key`):

```text
[SINK] topic=flink.demo.t_order op=update_after db=demo table=t_order key=v2:i1:43 ts=1700000000001 before_key=v2:i1:42 row={"id":43,"order_no":"A002"}
```

The row is only written when the option `log-payload` is on (it is on by default): it is the
option of the implementation, so it lives in its own namespace
(`cdc.sink.sink.options.log-payload`).

### The landings of the sink

Three landings ship with the project. They are **add-on jars**: the jar is dropped into the `lib/`
directory of the sink, the launcher puts that directory on the classpath and the `ServiceLoader`
finds the landing.

```bash
cp cdc-sink-jdbc/target/cdc-sink-jdbc.jar cdc-sink/lib/              # the generic landing
cp cdc-sink-postgresql/target/cdc-sink-postgresql.jar cdc-sink/lib/ # the PostgreSQL landing
cp cdc-sink-es/target/cdc-sink-es.jar cdc-sink/lib/                # the Elasticsearch landing
```

```bash
# the generic landing, into a MySQL
java -jar cdc-sink/target/cdc-sink.jar \
  --cdc.sink.mq.type=redis --cdc.sink.mq.options.host=127.0.0.1 \
  --cdc.sink.sink.type=jdbc \
  --cdc.sink.sink.options.url='jdbc:mysql://127.0.0.1:3306/demo?useSSL=false' \
  --cdc.sink.sink.options.username=root --cdc.sink.sink.options.password=root
```

**The generic JDBC landing (`cdc-sink-jdbc`, type `jdbc`)** works with any JDBC database. The
dialect is detected from the **live connection** (`DatabaseMetaData.getDatabaseProductName()`, the
URL is only the fallback), so a URL that is rewritten by a proxy cannot lead to the wrong dialect.

| Dialect      | The upsert                                                     | The conflict target |
| ------------ | -------------------------------------------------------------- | ------------------- |
| MySQL        | `INSERT ... ON DUPLICATE KEY UPDATE col=VALUES(col)`           | any unique key      |
| PostgreSQL   | `INSERT ... ON CONFLICT (keys) DO UPDATE SET col=EXCLUDED.col` | the primary key     |
| standard SQL | `MERGE INTO t USING (VALUES ...) s ON ...`                     | the primary key     |

**MySQL has no conflict target in its upsert**: `ON DUPLICATE KEY UPDATE` looks at every unique key
of the table, and it overwrites the row it conflicts with — even its primary key. When the table of
the destination has a unique key the conflict target does not cover, the landing writes the rows in
two steps instead: the rows that are in the destination are updated, the new ones are inserted. A
row that lands on the other unique key then fails the way it fails on PostgreSQL (a duplicate key
error), and the row of the destination is not touched. The tables without another unique key keep
the upsert above, and so do PostgreSQL and the standard SQL.

The **table of the destination is built out of the schema of the source** (the `cdc.schema`
header), the way the JDBC sink of Debezium does it: the table does not have to exist, the columns
and their types come from the schema, and the primary key of the source is the constraint of the
destination. A table that is already there with **another primary key** gets the one of the source
(a `DROP` and an `ADD`), whether the DDL of the source is applied or not: the conflict target of the
upsert has to be the one of the source, or the rows cannot be written.

The **schema of the destination** (the database in MySQL, the schema in PostgreSQL) is created
when it does not exist: the sink creates the table of the destination, and it creates the schema
of the table with it. The DDL of the source names the schema of the destination, so the schema is
created before the DDL is applied as well — otherwise the first `CREATE TABLE` of the source would
be refused by the destination (the schema is not there), and the sink would wait for ever for a
schema that cannot come on its own. A schema that is already there is **not** created again: a
database that asks for the right to create a schema would refuse it.

The **conflict target** is the primary key of the source, or the columns of the option
`key-columns` when it is set. **A table of the source without a primary key** has no conflict
target, so the landing writes the key of the message into a **technical column `__cdc_key`** and
puts a unique constraint on it (the key of a table without a primary key is the encoded values of
the row, see [the key](#key)).

The **changes of one row** of a batch are folded: only the last one of them is written, the others
are overwritten by it anyway (PostgreSQL refuses a statement that touches the same row twice). The
row is identified by the values of the conflict target, and they are encoded in an **unambiguous**
way (the type and the length of every value, the encoding of [the key](#key)): two different rows
never share that identity, so a row is never folded with another one. A plain join of the values
cannot do that: a value that holds the separator makes the identity of two rows identical, and a
NULL and an empty text are the same thing in such a join.

The **order of the binlog is kept**: the changes of a table that follow each other are written
together, and a change of table closes the group that waits. A transaction of the source may touch
several tables, and the order of its changes is a part of it: a change that inserts a row that
refers to a row of another table is only legal when the row it refers to is written first. A group
that held every change of a table would write the tables in the order of their first appearance,
and a transaction that is legal in the source would fail in the destination with a foreign key
that is broken. The **DDL of the source is applied where it stands**, between the changes that come
before it and the ones that come after it.

A change that has **no key** cannot be landed in a table without a primary key: the identity of the
row is the key of the message, so a capture that builds no key
(`--cdc.capture.mysql.key-strategy=NONE`) publishes changes that cannot be identified. The landing
**refuses** them instead of writing them: the technical column would be NULL (a NULL never
matches a unique constraint, so every change would insert a new row), and the changes of the batch
would be folded into one (only the last one of them would be written, the others would be lost
without a trace). The refusal is a permanent failure: with the default policy
(`cdc.sink.landing-policy=block`) the batch waits for an operator, with
`cdc.sink.landing-policy=skip` the change goes to the dead letter and the rest of the batch is
landed.

**An update whose row changed its identity** (its primary key changed) is landed in two steps: the
row of the old identity is deleted, then the new row is written. Without the delete the row of the
old primary key would stay in the destination next to the new one. The landing knows the old
identity out of the image before the change (see
[the image before an update](#the-image-before-an-update)): the values of the conflict target in
`before`, or `before_key` when the conflict target is the technical column. The rows that wait
are written before the delete, so that the order of the binlog is kept.

When the old identity **cannot be known** (a capture that does not publish the image before the
change, or a partial image of a table without a primary key), the change is **appended**: the row
of the destination is not replaced, and the landing logs a warning once per table. It does not
pretend that the row was replaced.

The **evolution of the schema** follows the rules of Debezium, with one addition — a column that
is too narrow is **widened** when that can be done without losing anything:

| The source                | The destination             | What happens                                                                                                   |
| ------------------------- | --------------------------- | -------------------------------------------------------------------------------------------------------------- |
| a new column              | the column is missing       | the column is added (nullable, without a default)                                                              |
| a wider column            | the column is narrower      | the column is widened (a longer text, a bigger integer, more precision)                                        |
| a different type          | the column has another type | nothing: a lossy conversion is never done, the difference is logged                                            |
| a narrower column         | the column is wider         | nothing: the value fits                                                                                        |
| a column that was dropped | the column is still there   | with `apply-ddl=true` the DDL of the source is executed, otherwise the column is kept and is no longer written |

A column that cannot be null is added **nullable and without a default**, the way the table above
says it is added: a column that cannot be null cannot be added to a table that already has rows
(PostgreSQL refuses it), and the rows that are already there have no value for it anyway. MySQL
accepts such a column and invents a value for those rows (the implicit default of the type); a null
says the same thing without inventing anything.

A **schema of the destination that cannot be evolved** (a constraint that the rows of the destination
break, a column that the destination refuses) is a permanent failure: the policy of the landing
decides what happens to the change (it waits for an operator, or it goes to the dead letter and the
rest of the batch is landed).

**An unsigned integer keeps every digit.** The values of the family of the `INT` are bound as 64 bit
numbers: the biggest unsigned `INT` is 4294967295, it does not fit into a signed 32 bit integer,
and a value that is truncated on the way becomes a negative number. The database then either writes
the value (the column of the destination is wide enough) or refuses it (it is not) — the refusal is
visible, a wrong value is not.

A **primary key that changes** is applied by the landing: it rewrites the constraint of the
destination (a `DROP` and an `ADD`), whether the DDL of the source is applied or not. The DDL of the
source comes **before** the rows it changes in the binlog, so a constraint that does not match when a
row is written is not fixed by any DDL afterwards — waiting for one would be waiting for something
that cannot come, and the upsert needs the conflict target now. When the duplicates of the table
prevent the new constraint, the batch fails.

A **row that does not fit** fails the **whole batch**, which is retried (the default). With
`error-policy=skip` the row is logged and skipped, the rest of the batch lands.

A **value that cannot be converted** (a text in a numeric column of the destination, a date that
is not a date, a binary value that is not base64) is a row that does not fit: the conversion fails
in the same way on every attempt, so it is a permanent failure and the landing policy decides what
happens to it (it waits for an operator, or it goes to the dead letter). The message says which
column it is and which kind of failure it is: the value of the source does not fit the type of the
column of the destination, or it does not even fit its own type.

A **time that is not a time of the day** is such a value: MySQL allows a negative time and a time
that is longer than a day (`838:59:59` is the longest one), the `TIME` of PostgreSQL is a time of
the day. The row does not fit the column of the destination, so it is a permanent failure as well.

**A DDL that cannot be applied** is a permanent failure too, and it fails in the same way on every
attempt: the landing does not apply a statement of the source that the destination does not
understand (the PostgreSQL landing refuses a DDL it cannot translate, for instance: a view of
MySQL is not a statement of PostgreSQL, and applying it as it is would fail in the database with
a syntax error that the sink could not tell from a transient failure). The landing policy decides
what happens to it (it waits for an operator, or it goes to the dead letter), and the option
`ddl-policy=skip` skips the DDL and writes it to the dead letter, so that it is not lost.

**A rename whose new name is in the destination already** is reconciled: the rows of the old table
are copied into the table of the new name (the rows of the new name are the newer ones, they win
when the two tables have a row with the same key) and the table of the old name is dropped. The
rows of a table travel on the topic of its name and the rename travels on the topic of its old
name, so the sink reads the two topics in any order: the table of the new name may be in the
destination when the rename is read, and the rename of it fails then (`Table 'x' already exists`).
A rename that the destination refuses anyway is an **error** in the log and not a line of INFO: the
tables of the destination are not the ones of the source, and the operator has to see it.

**A rename that gives the name of a table to another one** is applied in the order that frees the
name: the statement of MySQL renames the tables in the order it names them, and the table of the
new name has to be free when its pair is applied (`RENAME TABLE a TO b, b TO c` is applied as
`RENAME TABLE b TO c, a TO b`, otherwise the table `b` is in the way of its own rename). The rows
of the two tables are not merged: they are the rows of two different tables of the source.

**A conflict target that the destination does not have** (the primary key of the source is not a
column of the table of the destination, and the schema of the destination is not evolved) is a
permanent failure as well: the upsert cannot be built out of it. The landing policy decides what
happens to the change (it waits for an operator, or it goes to the dead letter).

**A column of the source that is named `f_ts` keeps its value.** The timestamp of the
materialization travels under its technical name (`__cdc_f_ts`), so it never takes the place of a
column of the source. The column of the destination that holds it is still named `f_ts` (the name
the option `include-f-ts` has always used), but when the source has a column of that name, that
column is the one that is written: the value of the source, not the wall clock of the capture.

#### The PostgreSQL landing (`cdc-sink-postgresql`, type `postgresql`)

The specialized landing: it carries the generic one with it (a single jar is enough) and adds what
PostgreSQL needs.

- **the fast path of `COPY`**: the rows of a batch are read with `COPY` into a temporary table
  (`CREATE TEMP TABLE ... (LIKE target) ON COMMIT DROP`) and then written into the target with a
  single `INSERT ... SELECT ... FROM staging ON CONFLICT (keys) DO UPDATE SET ...`. PostgreSQL
  cannot `COPY` into a table with an `ON CONFLICT`, hence the staging table. Below
  `copy-threshold` rows an ordinary `INSERT` is faster than a temporary table, so the fast path is
  used from that many rows on. The rows are rendered one at a time, when the driver asks for them,
  so the memory of the landing is the size of **one** row and not the size of the batch;
- **the types of PostgreSQL**: an unsigned integer becomes a `NUMERIC` of the size of its range
  (`BIGINT UNSIGNED` → `NUMERIC(20,0)`), a binary value becomes a `BYTEA`, a JSON document becomes
  a `JSONB`, a `TINYINT(1)` becomes a `BOOLEAN`, a `DATETIME` becomes a `TIMESTAMP`;
- **a boolean column of the destination is written as a boolean**: the 0 / 1 of a `TINYINT(1)` (or
  the bit of a `BIT(1)`) of the source becomes `false` / `true`. A value that is neither 0 nor 1
  does not fit into a boolean: the change is refused (a permanent failure, it is not retried for
  ever);
- **the DDL of MySQL translated**: with `apply-ddl=true` the statement of the source is translated
  into the statement of PostgreSQL (`CREATE TABLE`, `ALTER TABLE ADD|DROP|MODIFY|CHANGE COLUMN`,
  `DROP TABLE`, `TRUNCATE`, `RENAME TABLE`, `CREATE INDEX`): the backquotes become double quotes,
  the types are mapped, the options of the table (`ENGINE=`, `CHARSET=`, `COLLATE=`,
  `ROW_FORMAT=`) are dropped, an `AUTO_INCREMENT` becomes `GENERATED BY DEFAULT AS IDENTITY`, the
  keys and the indexes of the table become independent `CREATE INDEX` statements, and the foreign
  keys are dropped (the table they point at may not exist yet). What PostgreSQL does not know is
  dropped as well: the position of a column (`AFTER`, `FIRST`), the storage of a column
  (`COLUMN_FORMAT`, `STORAGE`) and the reference of a foreign key of a column. The defaults are
  translated: a bit literal (`b'0'`) becomes `false`, `true` or the number it stands for, and a
  string that MySQL writes with double quotes (`DEFAULT "0"`) becomes a string of PostgreSQL. A
  statement that this translation
  does not know (a view, for instance) is **refused** instead of being applied as it is: the
  syntax of MySQL is not the syntax of PostgreSQL, and the destination would answer with a syntax
  error that the sink could not tell from a transient failure. The refusal is a permanent
  failure, so the policy of the landing decides what happens to it.

The options of the landing are the ones of the generic JDBC landing, plus `copy` (whether the fast
path is used, `true` by default) and `copy-threshold` (the number of rows from which it is used,
`2` by default).

#### The Elasticsearch landing (`cdc-sink-es`, type `es`)

- the **index** of a table is `<db>.<table>` by default (the option `index-pattern` changes it); the
  name is put in lower case and the characters that Elasticsearch does not accept are replaced by
  an underscore. That is **not a one to one mapping**: the tables `T_Order` and `t_order` of the
  same database get the same name, and so do the tables `my order` and `my_order`. The rows of two
  such tables would overwrite each other, because the id of a document is the key of the row. The
  name of the index therefore carries the **identity of the table** (a digest of the database and of
  the table) when the name of the table does not survive the normalization as it is. The tables
  whose name is already the name of an index keep the index they have, so the indices that exist
  keep receiving their rows. The option `index-disambiguation` says when the identity is added:
  `auto` (the default, only when the normalization loses something), `always` (every index carries
  it) or `never` (no index carries it);
- the landing **refuses to write** when two tables of the source land in the same index all the
  same (the name of the index lost the difference between them): the rows of one of them would
  overwrite the rows of the other one, so nothing is written and the log says which tables share
  the index. Two tables that the operator puts in the same index on purpose (the pattern of the
  index does not tell them apart) are not refused;
- the **id of a document** is the key of the message (the primary key of the source), so a replay
  of a batch overwrites the document instead of creating a second one;
- a **capture that builds no key** (`--cdc.capture.mysql.key-strategy=NONE`) publishes no key: the
  id of a document is then the **digest of the content of the row**. The content is encoded in an
  unambiguous way before it is digested (the name, the type and the length of every column), so
  two different rows never share a document. The timestamp of the
  materialization (`__cdc_f_ts`) is not part of that content, so the id of a row is the same for every
  message of that row — a replay still overwrites the document instead of creating a second one;
- the **documents of the previous version** are removed when a row is written: the id of a row
  that has no key was the digest of an encoding that could not tell two rows apart, and the row
  moves to its new id — the old document must not stay next to the new one;
- an **update whose row changed its identity** (its primary key changed) deletes the document of
  the old identity before it writes the new one (the old id comes from the image before the change,
  see [the image before an update](#the-image-before-an-update)); without that delete the index
  would keep the document of the old id next to the new one;
- a **capture that builds no key** has no id to delete: the document of the row before the change
  is then the digest of the image before the change (the identity of a row is its content). That
  image has to carry every column of the table: when it is partial
  (`binlog_row_image=MINIMAL`) the id of the old document is not known, the change is appended and
  the landing says so in a warning;
- the **document** holds the columns of the row, and the metadata of the change (`op`, `db`,
  `table`, `source`, `key`, `ts`) in an object `__cdc` when the option `include-meta` is on (it is
  on by default);
- the **timestamp of the materialization** is the field `f_ts` (the option `include-f-ts` writes
  it): its value comes from the technical name of the protocol (`__cdc_f_ts`), so a column of the
  source that is named `f_ts` keeps its value — that column is the one that is written;
- the **mapping** is derived from the schema of the source and is sent with the creation of the
  index; a column that the source gains later is **added to the mapping** of the index, with the
  type that the creation uses — the cluster maps a column that it does not know by itself, and it
  maps a decimal to a floating point number, so the digits of the value would be lost behind the
  back of the landing. The columns that the index has are not touched: the type of a field
  belongs to the index, and the cluster refuses to change it;
- a batch is one **bulk request** (the NDJSON of the bulk API); a delete is a `delete` action
  without a document. The failures of the items of a bulk are **told apart**: a failure that is
  permanent (the document does not fit the mapping of the index, a date that is not a date) is the
  failure of one document, and the change is refused, so that the policy of the landing decides
  what happens to it (it waits for an operator, or it goes to the dead letter). A failure that is
  not known to be permanent (the cluster is busy, a shard is missing) is transient: the batch is
  retried and nothing is lost.

The values keep their type: a number stays a number, a date becomes a `date`, a binary value
stays the base64 string of the message, and a JSON document is decoded into the real document.

**The values are not rounded.** The type of a field of Elasticsearch says how many digits of a
value the cluster keeps, so the mapping is the contract of the values:

| The source                       | The field of the index                                                    |
| -------------------------------- | ------------------------------------------------------------------------- |
| an integer                       | `long`                                                                    |
| a big integer that is not signed | `unsigned_long` (the biggest unsigned 64 bit integer fits in it)          |
| a decimal                        | `scaled_float`, with the scale of the column (`decimal-handling=string` writes the digits of the decimal in a `keyword` instead) |
| a float / a double               | `float` / `double`                                                        |

A value that the field of the index cannot carry is **refused**: the cluster would round it, and a
rounded value is a value nobody can trust any more. The refusal is a failure that the sink does
not retry, so the policy of the landing decides what happens to the change: it waits for an
operator (`cdc.sink.landing-policy=block`, the default), or the change goes to the dead letter
(`cdc.sink.landing-policy=skip`). The mapping of the index is the truth about what the cluster
does with the values, so the values are checked against it: an index that exists already keeps
the mapping it has, and the columns that the source gains are added to it (with the types that
the creation of the index uses) before the values are checked.

**The versions of the cluster.** The landing speaks the protocol of the 8.19 of the client, and it
is verified against the **8 and the 9**: the same rows go into the two clusters, and the two give
the same answers — the **id of a document** is the same (it is the key of the message, and it does
not depend on the version of the cluster), the **mapping of an index** is the same (the type of
every field and the scaling factor of the decimals are the ones the landing derives from the
schema of the source), and the **numbers are not rounded** on either of them (a decimal keeps its
digits, and a big integer that is not signed keeps every one of the twenty digits it has). The
differences between the two versions of the cluster are therefore known, and they are not a
surprise of a deployment.

**The migration of the indices that exist.** The name of an index only changes for the tables whose
name does not survive the normalization as it is: the tables that keep the index they have are not
touched at all. A table that gets another index (the log of the landing names the index of every
table it opens) leaves its documents in the index it had: move them when the change is wanted, with
a `_reindex` of the old index into the new one (`POST /_reindex` with the `source` and the `dest`
of the two indices), and drop the old one when the rows are there. The tables that share an index
(the rows of one of them overwrote the rows of the other one) cannot be told apart any more in the
old index: the rows of the source are the truth, so the rows of the table that was not there are
the ones to remove.

### The options of an implementation

The options are read from a free form namespace of the configuration, and the keys are handed over
**verbatim** (the kebab case included — the name of an option in the configuration is the name of
the key in the code). The **camel case spelling of an option is the same option**: an option that
is named `max-poll-records` is read under the name `maxPollRecords` too, and the name with the
dashes wins when both are set:

| Namespace                     | Read by            | Example                                                                                      |
| ----------------------------- | ------------------ | -------------------------------------------------------------------------------------------- |
| `cdc.capture.offset-options.*` | the offset storage | `path` (file), `url` / `schema` / `table` / `source-id` / `auto-create` (jdbc), `path` / `connect` / `username` / `auth` (zookeeper), `host` / `port` / `key` (redis) |
| `cdc.capture.ha.options.*`     | the leader election | `url` (jdbc), `connect` / `session-timeout-ms` / `username` / `auth` (zookeeper), `host` / `port` / `lease-ms` (redis) |
| `cdc.capture.mq.options.*`     | the producer       | `bootstrap-servers` (kafka), `host` / `port` / `key-prefix` (redis), `namesrv` (rocketmq)   |
| `cdc.sink.mq.options.*`        | the consumer       | `bootstrap-servers` (kafka), `host` / `port` / `key-prefix` (redis), `namesrv` (rocketmq)   |
| `cdc.sink.sink.options.*`      | the landing        | `log-payload` (log), `url` / `schema` (jdbc), `hosts` / `index-pattern` (es)                |

The options of the message queue implementations:

| Implementation | Option                  | Default            | Meaning                                                                       |
| -------------- | ----------------------- | ------------------ | ----------------------------------------------------------------------------- |
| `kafka`        | `bootstrap-servers`     | `127.0.0.1:9092`   | the brokers, comma separated                                                  |
| `kafka`        | `topic-partitions`      | `1`                | the partitions of a topic that is created automatically                       |
| `kafka`        | `replication-factor`    | `1`                | the replication factor of a topic that is created automatically               |
| `kafka`        | `client-id`             | `cdc-capture` / `cdc-sink` | the client id of the producer / the consumer                          |
| `kafka`        | `auto-offset-reset`     | `earliest`         | where the consumer starts when there is no committed offset                  |
| `kafka`        | `max-poll-records`      | `500`              | the records of a single poll                                                 |
| `kafka`        | `ensure-topic-retry-ms` | `30000`            | how long a topic whose creation failed is not created again; creating a topic waits for the broker (30 seconds), and the wait is not paid by every record of a batch |
| `kafka`        | `max-request-size`      | `52428800`         | the maximum size of a record (50 MB); **it must not be bigger than the `message.max.bytes` of the broker** (1 MB by default): a record between the two is accepted by the client and refused by the broker for ever, and the delivery stops instead of retrying it |
| `redis`        | `host` / `port`         | `127.0.0.1` / `6379` | the Redis that holds the streams                                           |
| `redis`        | `auth` / `username`     | —                  | the password and the ACL user of the `AUTH` command                           |
| `redis`        | `database`              | `0`                | the index of the database                                                    |
| `redis`        | `timeout-ms`            | `5000`             | the timeout of a command                                                    |
| `redis`        | `key-prefix`            | —                  | the prefix of the stream keys; it isolates the deployments that share one Redis |
| `redis`        | `consumer-name`         | `<group>:<host>:<pid>` | the name of the consumer inside the group                                |
| `redis`        | `auto-offset-reset`     | `earliest`         | where the consumer group starts (`earliest` / `latest`)                      |
| `redis`        | `max-poll-records`      | `500`              | the entries of a single read                                                 |
| `redis`        | `claim-min-idle-ms`     | `30000`            | how long an unacknowledged entry waits before it is claimed from a dead consumer; it must be larger than the time the landing of a batch takes, or the same change is landed twice |
| `redis`        | `maxlen`                | `0`                | the maximum length of a stream (`XTRIM ... MAXLEN`); `0` does not trim the stream at all; the entries that a consumer group has not read yet are kept, so the cap cannot be honored while a sink is behind; a stream that has no consumer group is not trimmed at all |
| `redis`        | `maxlen-age-seconds`   | `0`                | how long an entry is kept in a stream (`XTRIM ... MINID`); `0` keeps the entries forever; the entries that are older are dropped, and only the ones that every group has read (Redis 6.2 or newer); a stream that has no consumer group is not trimmed at all |
| `redis`        | `registry-ttl-seconds`  | `604800`           | how long a topic stays in the registry of the topics after its last message (seven days); 0 keeps it forever |
| `redis`        | `tls`                   | `false`            | whether the connection to the Redis is encrypted                             |
| `redis`        | `tls-ca-file`           | the truststore of the JVM | the PEM file of the certificate of the authority that signed the certificate of the server |
| `redis`        | `tls-cert-file` / `tls-key-file` | —        | the certificate and the private key of the client (PKCS#8), for a mutual TLS   |
| `redis`        | `tls-verify-hostname`   | `true`             | whether the name of the host has to match the certificate of the server       |
| `rocketmq`     | `namesrv`               | `127.0.0.1:9876`   | the name server                                                               |
| `rocketmq`     | `topic-separator`       | `-`                | the separator of the physical topic name (RocketMQ has no dots); it has to be a character the broker accepts |
| `rocketmq`     | `consume-from-where`    | `earliest`         | where the consumer starts when there is no committed offset                  |
| `rocketmq`     | `consume-thread-max`    | `1`                | the consume threads; the order of the changes of a row depends on it         |
| `rocketmq`     | `producer-group`        | `cdc-capture`      | the group of the producer                                                    |
| `rocketmq`     | `send-timeout-ms`       | `3000`             | the timeout of a send                                                        |
| `rocketmq`     | `retry-times`           | `2`                | how many times a failed send is retried                                      |
| `rocketmq`     | `pull-batch-size`       | `32`               | the messages of a single pull                                                |
| `rocketmq`     | `max-reconsume-times`   | `16`               | how many times a message is redelivered after a failure                      |
| `rocketmq`     | `ack-timeout-ms`        | `600000`           | how long the consumer waits for the sink to land a message before it asks the broker for a redelivery|
| `rocketmq`     | `tls`                   | `false`            | whether the connection to the broker is encrypted                            |
| `rocketmq`     | `acl-access-key` / `acl-secret-key` | —    | the credentials of the ACL of the broker                                     |
| `rocketmq`     | `acl-hook-class`        | `org.apache.rocketmq.acl.common.AclClientRPCHook` | the class of the hook of the ACL (the jar that holds it is not a dependency, it is dropped into `lib/`) |

**The Kafka implementation hands over the options it does not know to the client of Kafka, as they
are** — that is how the security of the connection is configured:

```yaml
cdc:
  capture:
    mq:
      type: kafka
      options:
        bootstrap-servers: 10.0.0.9:9092
        security.protocol: SSL
        ssl.truststore.location: /etc/cdc/truststore.jks
        ssl.truststore.password: changeit
        sasl.mechanism: PLAIN
        sasl.jaas.config: "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"cdc\" password=\"secret\";"
```

The names of the properties are the ones of Kafka itself (with the dots), the options of the
implementation are the ones of the table above (with the dashes). The passthrough is applied to the
producer, to the consumer **and to both admin clients** (the one that creates the topics and the one
that reads the committed offsets), so that they all reach the broker the same way. The options of the
implementation are applied **after** the passthrough, so a deployment cannot break the producer by
naming one of its properties.

**The refusals that a broker does not recover from stop the delivery** instead of being retried
for ever (see [the delivery semantics](#delivery-semantics-at-least-once)): the record that will
never be delivered is named in the log, the offset of the capture does not move past the batch
(nothing is lost — the batch is replayed once the problem is repaired) and the readiness of the
capture says why. Every implementation knows its own:

| Implementation | The refusals that a retry cannot fix                                                                                                                                        |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kafka`        | the record is bigger than the broker accepts, the client is not allowed to write to the topic, the credentials are refused, the name of the topic is not acceptable         |
| `redis`        | the credentials are refused (`NOAUTH`, `WRONGPASS`, `NOPERM`), the key of the stream holds another type (`WRONGTYPE`), the server is a read only replica (`READONLY`)       |
| `rocketmq`     | the message is bigger than the broker accepts (the client checks the size itself, its own limit is 4 MB), the client is not allowed to write to the topic (`NO_PERMISSION`) |

The other failures are the ordinary ones, and they are retried: the broker is unreachable, the
name server is down (`No route info of this topic` — a name server that is down answers the same),
the delivery times out, the Redis server is out of memory.

The options of the JDBC implementations (`cdc-ha-jdbc`):

| Option              | Default                  | Meaning                                                                          |
| ------------------- | ------------------------ | -------------------------------------------------------------------------------- |
| `url`                | the URL of the source MySQL | the JDBC URL of the coordination database; **it decides the dialect** (MySQL, PostgreSQL, ...) |
| `username`           | the account of the source | the account                                                                       |
| `password`           | the password of the source | the password                                                                      |
| `driver`             | the driver of the URL     | the JDBC driver to load, e.g. `org.postgresql.Driver` (only needed when the driver is not on the classpath) |
| `schema`             | `cdc`                     | the schema of the offset table (the database in MySQL)                            |
| `table`              | `cdc_offset`              | the name of the offset table                                                      |
| `source-id`          | the identity of the capture | the identity of the stream, the key of the row of the offset (`cdc.capture.stream-id`); two tasks of the same source have two rows, and each of them has its own offset |
| `auto-create`        | `true`                    | whether the schema and the table are created when they do not exist              |

The driver of the database has to be on the classpath: the MySQL driver is already there (the
capture reads the schema of the source with it), the PostgreSQL driver is bundled into
`cdc-ha-jdbc.jar`.

The options of the ZooKeeper implementations (`cdc-ha-zookeeper`):

| Option                  | Default                | Meaning                                                                       |
| ----------------------- | ---------------------- | ----------------------------------------------------------------------------- |
| `connect`               | `127.0.0.1:2181`       | the connection string of the ensemble, comma separated for a cluster           |
| `session-timeout-ms`    | `10000`                | how long a session survives without a heartbeat; it bounds the failover       |
| `connection-timeout-ms` | `5000`                 | how long an operation waits for the connection                                |
| `retry-base-ms`         | `1000`                 | the base of the exponential backoff between two attempts                       |
| `retry-max-attempts`    | `5`                    | how many times an operation is retried                                         |
| `path`                  | `/cdc/<stream-id>/offset` | the path of the znode of the offset (only the offset storage)              |
| `username`              | —                      | the user of the digest authentication; it has to be set together with `auth`  |
| `auth`                  | —                      | the password of the user; the credential is `username:auth`                    |
| `acl`                   | derived from the credential | the ACL of the nodes, e.g. `auth:cdc:cdrwa`; without a credential the nodes are open to everyone |
| `tls`                   | `false`                | whether the connection to the ensemble is encrypted                            |
| `tls-ca-file`           | the truststore of the JVM | the PEM file of the certificate of the authority that signed the certificate of the server |
| `tls-cert-file` / `tls-key-file` | —        | the certificate and the private key of the client (PKCS#8), for a mutual TLS   |
| `tls-verify-hostname`   | `true`                 | whether the name of the host has to match the certificate of the server       |

```yaml
cdc:
  capture:
    offset-store: zookeeper
    offset-options:
      connect: 10.0.0.9:2181
      path: /cdc/10.0.0.9:3306/offset
      username: cdc
      auth: the-password-of-the-user
    ha:
      elector: zookeeper
      lock-name: /cdc/10.0.0.9:3306/election
      options:
        connect: 10.0.0.9:2181
        session-timeout-ms: 10000
        username: cdc
        auth: the-password-of-the-user
```

The options of the Redis implementations (`cdc-ha-redis`):

| Option           | Default          | Meaning                                                                       |
| ---------------- | ---------------- | ----------------------------------------------------------------------------- |
| `host`           | `127.0.0.1`      | the address of the Redis                                                      |
| `port`           | `6379`           | the port of the Redis                                                         |
| `auth`           | —                | the password of the `AUTH` command                                            |
| `username`       | —                | the name of the ACL user                                                      |
| `database`       | `0`              | the index of the database                                                     |
| `timeout-ms`     | `5000`           | how long an operation waits for the Redis                                     |
| `key-prefix`     | —                | the prefix of the keys; it isolates the deployments that share one Redis      |
| `key`            | `cdc:offset:<stream-id>` | the key of the hash of the offset (only the offset storage)           |
| `lease-ms`       | `10000`          | how long the lock of the election survives without a renewal; it bounds the failover |
| `tls`            | `false`          | whether the connection to the Redis is encrypted                          |
| `tls-ca-file`    | the truststore of the JVM | the PEM file of the certificate of the authority that signed the certificate of the server |
| `tls-cert-file` / `tls-key-file` | —        | the certificate and the private key of the client (PKCS#8), for a mutual TLS |
| `tls-verify-hostname` | `true`      | whether the name of the host has to match the certificate of the server   |

```yaml
cdc:
  capture:
    offset-store: redis
    offset-options:
      host: 10.0.0.9
      port: 6379
      key-prefix: "cdc-prod:"
    ha:
      elector: redis
      options:
        host: 10.0.0.9
        port: 6379
        key-prefix: "cdc-prod:"
        lease-ms: 10000
```

An option that an implementation does not understand is ignored, so one configuration can carry the
options of several implementations at the same time.

The options of the **generic JDBC landing** (`cdc-sink-jdbc`, and the PostgreSQL landing with them):

| Option                          | Default                       | Meaning                                                                           |
| ------------------------------- | ----------------------------- | --------------------------------------------------------------------------------- |
| `url`                           | —                             | the JDBC URL of the destination (**required**)                                    |
| `username`                      | —                             | the account                                                                       |
| `password`                      | —                             | the password                                                                      |
| `driver`                        | —                             | the class of the driver, when the automatic discovery of JDBC 4 does not find it  |
| `schema`                        | the database of the source    | the schema of the destination (a schema in PostgreSQL, a database in MySQL)       |
| `table-prefix` / `table-suffix` | —                             | the mapping of the names of the tables                                            |
| `key-columns`                   | the primary key of the source | the columns of the conflict target of the upsert, comma separated                 |
| `apply-ddl`                     | `false`                       | whether the DDL of the source is applied to the destination                       |
| `ddl-policy`                    | `fail`                        | `fail` (a DDL that cannot be applied is a permanent failure) or `skip` (it is logged, skipped and written to the dead letter) |
| `schema-evolution`              | `basic`                       | `basic` (a column that is missing is added) or `none` (the table has to exist)    |
| `error-policy`                  | `fail`                        | `fail` (the batch fails and is retried) or `skip` (the row is logged and skipped) |
| `batch-size`                    | `500`                         | the number of rows of one JDBC batch                                              |
| `auto-create`                   | `true`                        | whether a table that does not exist is created                                    |
| `include-f-ts`                  | `false`                       | whether the column `f_ts` of the destination (the timestamp of the materialization) is written |
| `connect-timeout-ms`            | `10000`                       | the timeout of the connection                                                     |

The options of the **PostgreSQL landing** (`cdc-sink-postgresql`) are the ones above, plus:

| Option           | Default | Meaning                                                                                       |
| ---------------- | ------- | --------------------------------------------------------------------------------------------- |
| `copy`           | `true`  | whether the rows are read with `COPY` (the fast path) or with an ordinary `INSERT`            |
| `copy-threshold` | `2`     | the number of rows from which the fast path is used (below it an ordinary `INSERT` is faster) |

The options of the **Elasticsearch landing** (`cdc-sink-es`):

| Option               | Default                 | Meaning                                                                              |
| -------------------- | ----------------------- | ------------------------------------------------------------------------------------ |
| `hosts`              | `http://127.0.0.1:9200` | the hosts of the cluster, comma separated                                            |
| `username`           | —                       | the user of the credentials                                                          |
| `password`           | —                       | the password of the credentials                                                      |
| `index-pattern`      | `{db}.{table}`          | the name of the index of a table; the placeholders `{db}` and `{table}` are replaced |
| `index-disambiguation` | `auto`                | when the name of the index carries the identity of the table (a digest of the database and of the table): `auto` (when the name of the table does not survive the normalization as it is), `always` or `never` |
| `include-meta`       | `true`                  | whether the metadata of the change is added to the document (the object `__cdc`)     |
| `include-f-ts`       | `false`                 | whether the column `f_ts` of the document (the timestamp of the materialization) is written |
| `auto-create`        | `true`                  | whether an index that does not exist is created (with the mapping)                   |
| `bulk-size`          | `500`                   | the number of actions of one bulk request                                            |
| `decimal-handling`   | `scaled-float`          | how a decimal of the source is carried: `scaled-float` (a number of the scale of the column) or `string` (its digits, in a `keyword`) |
| `timeout-ms`         | `30000`                 | the timeout of a request                                                             |
| `connect-timeout-ms` | `10000`                 | the timeout of the connection                                                        |
| `ssl`                | `false`                 | whether the hosts without a scheme speak HTTPS                                       |
| `trust-cert`         | `false`                 | whether the certificate of the server is trusted (the TLS is not verified)           |
| `ca-cert`            | —                       | the path of the certificate of the authority                                         |

### Writing an implementation

```java
package com.example.zk;

import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreProvider;

public class ZookeeperOffsetStoreProvider implements OffsetStoreProvider {

    @Override
    public String type() {
        return "zookeeper";
    }

    @Override
    public OffsetStore create(OffsetStoreContext context) {
        // context.sourceId()     -> the identity of the stream
        // context.options()      -> the options of cdc.capture.offset-options.*
        // context.jdbcUrl() etc. -> the connection to the source MySQL
        return new ZookeeperOffsetStore(context.sourceId(), context.options());
    }
}
```

plus the service file:

```text
META-INF/services/com.dyrnq.cdc.spi.offset.OffsetStoreProvider
```

```text
com.example.zk.ZookeeperOffsetStoreProvider
```

The jar only has to depend on `cdc-spi` (which depends on `cdc-model`): **not** on the capture
application, and not on Solon.

The same holds for the message queue. A provider creates the two ends of the queue:

```java
package com.example.pulsar;

import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.MqProvider;

public class PulsarMqProvider implements MqProvider {

    @Override
    public String type() {
        return "pulsar";
    }

    @Override
    public MqProducer createProducer(MqContext context) {
        // context.env()        -> PROD / TEST, it decides the topic naming
        // context.options()    -> the options of cdc.capture.mq.options.*
        return new PulsarMqProducer(context);
    }

    @Override
    public MqConsumer createConsumer(MqContext context) {
        // context.groupId()    -> the consumer group
        // context.topics()     -> the explicitly subscribed topics
        // context.topicPattern()-> the pattern of the topics
        // context.options()    -> the options of cdc.sink.mq.options.*
        return new PulsarMqConsumer(context);
    }
}
```

plus the service file:

```text
META-INF/services/com.dyrnq.cdc.spi.mq.MqProvider
```

```text
com.example.pulsar.PulsarMqProvider
```

The landing of the sink is a contract of its own: the writer receives the changes of a batch
and lands them.

```java
package com.example.iceberg;

import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkProvider;
import com.dyrnq.cdc.spi.sink.SinkWriter;

public class IcebergSinkProvider implements SinkProvider {

    @Override
    public String type() {
        return "iceberg";
    }

    @Override
    public SinkWriter createWriter(SinkContext context) {
        // context.groupId()    -> the consumer group of the sink
        // context.topics()     -> the explicitly subscribed topics
        // context.options()    -> the options of cdc.sink.sink.options.*
        return new IcebergSinkWriter(context);
    }

    @Override
    public void validate(SinkContext context) {
        // the options are checked before the consumption starts, without touching the
        // destination: a missing option is a wrong configuration, not a transient failure
        IcebergSinkOptions.from(context.options());
    }
}
```

plus the service file:

```text
META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider
```

```text
com.example.iceberg.IcebergSinkProvider
```

The writer itself lands the changes of a batch; it has to be idempotent, because the batch is
replayed when the process dies between the landing and the commit of the offset.

```java
public class JdbcSinkWriter implements SinkWriter {

    @Override
    public void write(List<SinkRecord> records) throws Exception {
        for (SinkRecord record : records) {
            if (record.isDdl()) {
                applyTheDdl(record.ddl());
                continue;
            }
            // an upsert by the primary key: the batch can be replayed
            upsert(record.database(), record.table(), record.key(), record.row());
        }
    }
}
```

A landing that has to **replace** a row whose identity changed (its primary key changed) uses the
image before the change: when `beforeKey()` is not the key of the change, the row of the old
identity is removed before the new one is written.

```java
if (record.beforeKey() != null && !record.beforeKey().equals(record.key())) {
    delete(record.database(), record.table(), record.beforeKey());
}
```

A landing that can tell a permanent failure from a transient one says so: it throws a
`NonRetryableException` with the change that cannot be landed. The sink then applies its landing
policy (`cdc.sink.landing-policy`): it waits for an operator (the default, nothing is lost) or it
writes the change to the dead letter and goes on with the rest of the batch.

```java
public class IcebergSinkWriter implements SinkWriter {

    @Override
    public void write(List<SinkRecord> records) throws Exception {
        for (SinkRecord record : records) {
            try {
                upsert(record.database(), record.table(), record.key(), record.row());
            } catch (ValueTooLongException e) {
                // the change will never land: the sink puts it aside
                throw new NonRetryableException(record, "the value is too long: " + e.getMessage(), e);
            }
        }
    }
}
```

A landing that skips a change on purpose reports it to the sink, so that the change is written to
the dead letter instead of being lost:

```java
context.skipped().onSkipped(record, "the row does not fit the destination");
```

The name of an unknown type is rejected with the list of the types that are on the classpath:

```text
java.lang.IllegalArgumentException: Unknown offset store type 'etcd', the known ones are: [file].
Only the file storage is built in: the shared ones are add-on jars that have to be put into the
lib/ directory of the capture.
```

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

## Semantics and operational notes

### Delivery semantics: at-least-once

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

### A message that cannot be decoded (the poison messages)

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

### A change that cannot be landed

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

### Backpressure

Inside capture there is a bounded queue: the queue is full → the binlog thread blocks → the TCP
backpressure goes back to MySQL → the binlog of the source database piles up on the server side.
**Being slow is fine, losing data is not**. If the `queue.size` in `/status` keeps approaching
`queue.capacity`, the downstream (or the MQ) cannot keep up.

### The first start: the snapshot of the source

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

### Offset resumption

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
  [High availability](#high-availability-leader-election)). It survives the loss of the process and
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
[Extension points](#extension-points-java-spi)).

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

### Scaling

- capture: the stream itself **cannot be sharded** (a binlog dump is one ordered stream), but
  several capture replicas **can be deployed for availability** — they compete for the lock of the
  coordination database and exactly one of them captures (see
  [High availability](#high-availability-leader-election)). The `server-id` of every replica has to
  be different.
- sink: just add replicas, but **the concurrency ceiling = the number of topic partitions**. The
  partition count is fixed when capture creates the topic; to add partitions afterwards you have to
  change the topic configuration and restart capture (an already existing topic is not modified).
  On RocketMQ the ceiling is the number of **queues** of the topic, and the consumer of the sink
  consumes with one thread by default (`consume-thread-max`), because the order of the changes of a
  row depends on it. On the Redis Streams a topic is a single stream, so its ceiling is **one**
  consumer at a time: the replicas of the group share the work of the topics, but they never
  process one topic in parallel.

### Table schema guard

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

#### The schema of a position that lies before a DDL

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

#### The row image of the source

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

#### The transactions of the source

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

#### The XA transactions of the source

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

### The logs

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
   [Offset resumption](#offset-resumption)).
3. The source has to send the **whole row**: with **`binlog_row_image=MINIMAL`** (the default of
   MySQL) the row of an UPDATE only contains "the changed columns + the primary key columns", not
   the whole row (the Debezium connector behaves the same way), and the value of a column that is
   not in the image of a row is **not known** — it is not NULL. The landing writes the row as it
   is (an upsert of the whole row), so the columns that are not in the image would be written as
   NULL and the values of the destination would be destroyed. The capture therefore does not
   publish such a row (it blocks on it, the offset does not move past it) and it does not start
   with such a source: `FULL` is **required** for the source (see
   [The row image of the source](#the-row-image-of-the-source)). The image **before** the change
   is partial as well, so the identity of the row before it cannot always be computed: for a table
   **without a primary key** the key is the whole row, and a partial image does not carry the
   columns that did not change — such an update is appended (the landing logs a warning), the old
   row stays. A table **with** a primary key is not affected: the primary key is always in the
   image.
   With **`binlog_row_metadata=MINIMAL`** (the default) the binlog carries no column names at all:
   the capture cannot rebuild the schema of a position that lies before a DDL, so it blocks on the
   rows of that window until the source sends the names (see
   [Table schema guard](#table-schema-guard)). `FULL` is recommended for the source.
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
   [the state of the connection to the backend](#the-state-of-the-connection-to-the-backend)).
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
    message is the encoded values of the row (see [the key](#key)), so the landing writes it into the technical
    column `__cdc_key`. The consequence is that the identity of such a row is the whole row: an
    update that changes any column changes the identity, so the landing deletes the row of the old
    identity and writes the new one. A table that has a primary key is the supported case — with
    it, an update that does not change the primary key replaces the row in place.
16. **A primary key that changes in an UPDATE is replaced, not duplicated**: the capture publishes
    the image **before** the update as well (see
    [the image before an update](#the-image-before-an-update)), so the landing deletes the row of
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

---

## Development

The project ships a Maven Wrapper, so a local Maven installation is not required:

```bash
./mvnw clean install          # full build + unit tests
./mvnw -pl cdc-mysql test     # run a single module only
```

`./mvnw` downloads Maven 3.9.9 on the first run and verifies it against the SHA-256 recorded in
`.mvn/wrapper/maven-wrapper.properties`. The distribution is fetched from a mirror; override the
location with `MVNW_REPOURL=https://your.mirror/maven` if your network requires another one.

### Code formatting (Spotless)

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

### The matrix of the combinations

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

### The version of MySQL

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

### The authentication of the capture

The capture connects to the source without TLS, so the account of the capture authenticates with
`caching_sha2_password` (the plugin of MySQL 8.0 and later, and the only one of 9.x): the
handshake of that plugin exchanges the public key of the server, and the server has to be able to
give it. The matrix names the plugin of the account explicitly instead of taking the default of
the server, and every cell checks two things: the plugin of the account is `caching_sha2_password`,
and the source generates the keys of the RSA
(`caching_sha2_password_auto_generate_rsa_keys`). A source before 8.0 does not know the plugin:
the account keeps the plugin of the server (`mysql_native_password`) there, and the cell does not
check the authentication.

### The faults of the cells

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

### Directory

```bash
cdc/
├── pom.xml                 aggregation + dependencyManagement + pluginManagement
├── mvnw, mvnw.cmd          Maven Wrapper (script only, no jar in the repository)
├── .mvn/
│   ├── jvm.config          the add-exports flags needed by palantir-java-format
│   └── wrapper/            maven-wrapper.properties (Maven version + distribution URL)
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

### Packaging and image

```bash
./mvnw clean package -DskipTests
docker build -t cdc-capture:0.1.1 cdc-capture
docker build -t cdc-sink:0.1.1 cdc-sink
```

The build produces the archives of the distribution as well: `cdc-capture/target/cdc-capture-<version>-bin.tar.gz`
and `cdc-sink/target/cdc-sink-<version>-bin.tar.gz`. They hold the fat jar, the add-ons, the
configuration and the scripts of the service (see
[The distribution](#the-distribution-the-archives-of-the-release)).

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
