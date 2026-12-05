# Sink image (MQ -> target storage, horizontally scalable)
#
# How to build (build the jar first, then the image):
#   ./mvnw clean package -DskipTests
#   docker build -t cdc-sink:0.1.0 cdc-sink
#   docker run -d --name cdc-sink-1 \
#     -e CDC_ARGS="--cdc.sink.mq.type=kafka --cdc.sink.mq.options.bootstrap-servers=10.0.0.9:9092 \
#                   --cdc.sink.mq.group-id=cdc-sink" \
#     -v /opt/cdc/cdc-mq-kafka.jar:/app/lib/cdc-mq-kafka.jar \
#     -p 8091:8091 cdc-sink:0.1.0
#
# Multiple replicas can be started in the same consumer group, consuming in parallel over the topic partitions.
#
# The implementations of the message queue are add-on jars: no implementation is built in, they
# are mounted into /app/lib to enable them (for instance -v
# /opt/cdc/cdc-mq-kafka.jar:/app/lib/cdc-mq-kafka.jar together with
# --cdc.sink.mq.type=kafka in CDC_ARGS, or -v
# /opt/cdc/cdc-mq-rocketmq.jar:/app/lib/cdc-mq-rocketmq.jar together with
# --cdc.sink.mq.type=rocketmq in CDC_ARGS).
#
# The landing is an add-on jar in the same way: the built-in one is "log" (the changes are written
# to the log), a real destination is mounted into /app/lib and named in CDC_ARGS
# (for instance -v /opt/cdc/cdc-sink-jdbc.jar:/app/lib/cdc-sink-jdbc.jar
# together with --cdc.sink.sink.type=jdbc).
#
# Base image: Ubuntu 24.04 LTS (noble) with the Temurin JRE 21.
# The image ships the tzdata, so -Duser.timezone=Asia/Shanghai resolves.
FROM eclipse-temurin:21-jre-noble

ENV TZ=Asia/Shanghai \
    JAVA_OPTS="-Xms512m -Xmx1g -XX:+ExitOnOutOfMemoryError" \
    CDC_ARGS="" \
    CDC_JAR=/app/cdc-sink.jar \
    CDC_LIB=/app/lib \
    CDC_HEALTH_URL="http://localhost:8091/ready"

WORKDIR /app
COPY target/cdc-sink.jar /app/cdc-sink.jar
COPY bin/cdc-sink /app/bin/cdc-sink

RUN useradd -r -u 10001 cdc \
    && chmod +x /app/bin/cdc-sink \
    && mkdir -p /app/lib \
    && chown -R cdc:cdc /app
USER cdc

EXPOSE 8091

# The readiness of the process: /health only tells that the process is alive, /ready tells that
# it can do its work (the destination is reachable, the sink is not stuck). A sink that lands
# nothing is not healthy, and the operator has to see it.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS "$CDC_HEALTH_URL" > /dev/null || exit 1

# The launcher puts the add-ons of /app/lib on the classpath.
ENTRYPOINT ["sh", "-c", "exec /app/bin/cdc-sink $CDC_ARGS"]
