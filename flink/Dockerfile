# Custom Apache Flink 1.19 image pre-loaded with Kafka SQL, JDBC, and MySQL JARs.
# Baking connector JARs into /opt/flink/lib avoids slow runtime downloads and
# ensures both JobManager and TaskManager have identical classpaths.
FROM flink:1.19-java17

ARG KAFKA_CONNECTOR_VERSION=3.2.0-1.19
ARG JDBC_CONNECTOR_VERSION=3.2.0-1.19
ARG MYSQL_DRIVER_VERSION=8.4.0

RUN set -eux; \
    apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*; \
    curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"; \
    curl -fsSL -o /opt/flink/lib/flink-connector-jdbc-${JDBC_CONNECTOR_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/${JDBC_CONNECTOR_VERSION}/flink-connector-jdbc-${JDBC_CONNECTOR_VERSION}.jar"; \
    curl -fsSL -o /opt/flink/lib/mysql-connector-j-${MYSQL_DRIVER_VERSION}.jar \
      "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/${MYSQL_DRIVER_VERSION}/mysql-connector-j-${MYSQL_DRIVER_VERSION}.jar"; \
    mkdir -p /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/sql; \
    chown -R flink:flink /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/sql
