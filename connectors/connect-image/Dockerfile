# Kafka Connect 이미지(CDC-R4). Strimzi의 Kafka 이미지에 Debezium PostgreSQL 커넥터와 Avro 컨버터를 넣는다.
# scripts/images.sh가 빌드해 클러스터의 저장소에 올린다. 태그는 environments/local/images.yaml의 connect다.
# 이 파일이나 pom.xml을 바꾸면 그 태그의 끝 번호를 올린다(같은 태그는 다시 빌드하지 않는다).
FROM maven:3.9.16-eclipse-temurin-17@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584 AS plugins

ARG DEBEZIUM_VERSION=3.8.0.Final
ARG DEBEZIUM_SHA512=600d5d9de7ae7a40ad5b5ffd7b8dc02a59b70e5bb9c69ea95091ffe164df07d30394f546544575a430c4362e9c763282b2bca7019f71932d07ed05d59537cba5

WORKDIR /build
RUN curl --fail --silent --show-error --location --output debezium.tar.gz \
      "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
    && echo "${DEBEZIUM_SHA512}  debezium.tar.gz" | sha512sum --check --quiet \
    && mkdir -p plugins/debezium-postgres \
    && tar --extract --gzip --file debezium.tar.gz --directory plugins/debezium-postgres --strip-components 1
COPY pom.xml .
RUN mvn --quiet --batch-mode dependency:copy-dependencies \
      -DincludeScope=runtime -DoutputDirectory=/build/plugins/confluent-avro

FROM quay.io/strimzi/kafka:1.4.0-kafka-4.4.0@sha256:701c73e93a5f3b0036b1007332eaa7a333aa164be9e623297062f9b3fda010a0
# 플러그인마다 폴더 하나다. Connect가 폴더별로 클래스를 따로 올린다.
COPY --from=plugins --chown=1001:0 /build/plugins/ /opt/kafka/plugins/
