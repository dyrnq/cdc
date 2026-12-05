# Capture image (MySQL binlog -> MQ, single instance / single process)
#
# How to build (build the jar first, then the image):
#   ./mvnw clean package -DskipTests
#   docker build -t cdc-capture:0.1.0 cdc-capture
#   docker run -d --name cdc-capture \
#     -e CDC_ARGS="--cdc.capture.mysql.host=10.0.0.9 --cdc.capture.mq.type=kafka \
#                   --cdc.capture.mq.options.bootstrap-servers=10.0.0.9:9092" \
#     -v /opt/cdc/cdc-mq-kafka.jar:/app/lib/cdc-mq-kafka.jar \
#     -v /data/cdc-capture:/app/data \
#     -p 8090:8090 cdc-capture:0.1.0
#
# The implementations of the message queue are add-on jars: no implementation is built in, they
# are mounted into /app/lib to enable them (for instance -v
# /opt/cdc/cdc-mq-kafka.jar:/app/lib/cdc-mq-kafka.jar together with
# --cdc.capture.mq.type=kafka in CDC_ARGS, or -v
# /opt/cdc/cdc-mq-rocketmq.jar:/app/lib/cdc-mq-rocketmq.jar together with
# --cdc.capture.mq.type=rocketmq in CDC_ARGS).
#
# The backends of the HA mode are add-on jars as well: they are mounted into /app/lib to enable the
# HA mode (for instance -v /opt/cdc/cdc-ha-jdbc.jar:/app/lib/cdc-ha-jdbc.jar together with
# --cdc.capture.ha.elector=jdbc in CDC_ARGS).
#
# Base image: Ubuntu 24.04 LTS (noble) with the Temurin JRE 21.
# The image ships the tzdata, so -Duser.timezone=Asia/Shanghai resolves.
FROM eclipse-temurin:21-jre-noble

ENV TZ=Asia/Shanghai \
    JAVA_OPTS="-Xms512m -Xmx1g -XX:+ExitOnOutOfMemoryError" \
    CDC_ARGS="" \
    CDC_JAR=/app/cdc-capture.jar \
    CDC_LIB=/app/lib \
    CDC_HEALTH_URL="http://localhost:8090/ready"

WORKDIR /app
COPY target/cdc-capture.jar /app/cdc-capture.jar
COPY bin/cdc-capture /app/bin/cdc-capture

# The process runs as the unprivileged user cdc (uid 10001). The offset
# directory is created and chowned here, before the volume is declared: a
# VOLUME instruction freezes the ownership of the directory at that point, so
# a named volume mounted later inherits uid 10001 and is writable as is.
RUN useradd -r -u 10001 cdc \
    && chmod +x /app/bin/cdc-capture \
    && mkdir -p /app/data /app/lib \
    && chown -R cdc:cdc /app

USER cdc

# Offset file directory: it must be mounted as a volume, otherwise a restart
# replays the whole stream from the beginning.
VOLUME ["/app/data"]

EXPOSE 8090

# The readiness of the process: /health only tells that the process is alive, /ready tells that
# it can do its work (the source is connected, the capture is not stuck). A capture that does
# not capture is not healthy, and the operator has to see it.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS "$CDC_HEALTH_URL" > /dev/null || exit 1

# The launcher puts the backends of /app/lib on the classpath. user.timezone must match the
# one of the source database, otherwise time columns are rendered differently.
ENTRYPOINT ["sh", "-c", "exec /app/bin/cdc-capture $CDC_ARGS"]
