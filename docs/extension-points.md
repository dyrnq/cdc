# Extension points (Java SPI)

The four contracts of the SPI and the way to write an implementation of them. The overview of the
project is in the [readme](../README.md).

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

## The four contracts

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

## The landing of the sink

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
[the key](wire-format.md#key)), the type of the change, the names of the source database and table, the statement of a DDL,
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

## The landings of the sink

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
the row, see [the key](wire-format.md#key)).

The **changes of one row** of a batch are folded: only the last one of them is written, the others
are overwritten by it anyway (PostgreSQL refuses a statement that touches the same row twice). The
row is identified by the values of the conflict target, and they are encoded in an **unambiguous**
way (the type and the length of every value, the encoding of [the key](wire-format.md#key)): two different rows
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
[the image before an update](wire-format.md#the-image-before-an-update)): the values of the conflict target in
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

### The PostgreSQL landing (`cdc-sink-postgresql`, type `postgresql`)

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

### The Elasticsearch landing (`cdc-sink-es`, type `es`)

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
  see [the image before an update](wire-format.md#the-image-before-an-update)); without that delete the index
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

## The options of an implementation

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
for ever (see [the delivery semantics](operations.md#delivery-semantics-at-least-once)): the record that will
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

## Writing an implementation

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
