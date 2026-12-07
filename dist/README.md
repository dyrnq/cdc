# The distribution

This archive holds one of the two applications of the project: the **capture** (the binlog of
MySQL into a message queue) or the **sink** (a message queue into a target storage). The name of
the jar in the directory says which one it is.

## The layout

```text
cdc-<application>-<version>/
  cdc-<application>.jar   the application itself (the fat jar)
  bin/                    the launcher and the scripts of the service
  conf/app.yml            the configuration
  lib/                    the add-ons: the implementations of the message queue, the backends of
                          the HA mode and the landings, with the libraries they need
  LICENSE                 the license of the project
```

## The first start

1. Edit `conf/app.yml`: the address of MySQL, the type of the message queue, the type of the
   landing. Every option can also be given on the command line, which has the priority over the
   file.
2. Start the application:

   ```bash
   ./bin/start.sh
   ```

   The log of the process is in `logs/`. The scripts of the service are:

   | script | what it does |
   |---|---|
   | `start.sh` | starts the application in the background |
   | `stop.sh` | stops it |
   | `status.sh` | tells whether it runs (the exit code says it too) |
   | `restart.sh` | stops it and starts it again, with the arguments of the last start |
   | `logs.sh` | follows the log |

   The launcher itself is also there: `./bin/cdc-capture --cdc.capture.mysql.host=10.0.0.9`
   runs the application in the foreground, which is what a container or a supervisor wants.

## The two sides of a pipeline

The capture publishes the changes and the sink reads them back, so the two must agree on three
points, or the sink waits for ever:

| what | the capture | the sink |
|---|---|---|
| the queue | `cdc.capture.mq.type` | `cdc.sink.mq.type` — the same value |
| the broker | the host of the queue | the same host |
| the environment | `cdc.capture.mq.env` | `cdc.sink.mq.env` — the same value: it decides the namespace of the topics |

The line of the log that says that the producer (or the consumer) is created names the broker
that the side reaches: the two lines must be the same.

## The add-ons

Everything the application needs is in `lib/`: the implementations of the message queue (Kafka,
the Redis Streams, RocketMQ), the backends of the HA mode (a JDBC database, Redis, ZooKeeper) and
the landings (a JDBC database, PostgreSQL, Elasticsearch). They are discovered when the
application starts, and the configuration names the one that is used:

```yaml
cdc:
  capture:
    mq:
      type: kafka        # kafka, redis, rocketmq
    offset-store:        # file, jdbc, redis, zookeeper
      type: zookeeper
    ha:
      elector:
        type: zookeeper
```

An add-on that is not used costs nothing but the space of its jar. The jars of the add-ons carry
the libraries they need, so the directory is big: the RocketMQ one alone is about 100 MB.

## The requirements

A Java 21 runtime (or newer). Nothing else: the archive holds everything else.

The ports are 8090 for the capture and 8091 for the sink.
