# Wire format contract

The contract of the messages that travel from the capture to the sink: the topic, the body, the key,
the headers and the schema of the table. The overview of the project is in the
[readme](../README.md).

## Topic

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

## Body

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

## The image before an update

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
[The row image of the source](operations.md#the-row-image-of-the-source)).

The other changes (an INSERT, a DELETE, a DDL) carry no `before` and no `before_key`.

## Key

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
[Elasticsearch landing](extension-points.md#the-elasticsearch-landing-cdc-sink-es-type-es) does it with the content of
the row.

### The migration of the keys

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

## Headers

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

## The schema of the table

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
values (see [the landings of the sink](extension-points.md#the-landings-of-the-sink)).

## Value rendering rules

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
