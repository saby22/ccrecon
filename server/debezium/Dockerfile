# Extends debezium/connect with Confluent's Protobuf converter.
# Downloads the full connector zip from Confluent Hub API — includes all
# transitive dependencies, no manual JAR tracking needed.
FROM quay.io/debezium/connect:3.0

USER root

RUN curl -fsSL -o /tmp/protobuf-converter.zip \
    "https://api.hub.confluent.io/api/plugins/confluentinc/kafka-connect-protobuf-converter/versions/7.9.0/archive" && \
    mkdir -p /kafka/connect/confluent-protobuf && \
    unzip -j /tmp/protobuf-converter.zip "*/lib/*.jar" -d /kafka/connect/confluent-protobuf && \
    rm /tmp/protobuf-converter.zip

USER 1001
