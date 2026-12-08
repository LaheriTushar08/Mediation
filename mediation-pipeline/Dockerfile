# syntax=docker/dockerfile:1
FROM maven:3.9.9-eclipse-temurin-17 AS builder
WORKDIR /build

COPY pom.xml .
COPY common/pom.xml common/
COPY stream-processor/pom.xml stream-processor/
COPY file-source/pom.xml file-source/
COPY file-sink/pom.xml file-sink/

COPY common/src common/src
COPY stream-processor/src stream-processor/src
COPY file-source/src file-source/src
COPY file-sink/src file-sink/src

RUN mvn -q -DskipTests package

FROM eclipse-temurin:17-jre
ARG MODULE
WORKDIR /app

COPY --from=builder /build/${MODULE}/target/${MODULE}.jar /app/app.jar

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
