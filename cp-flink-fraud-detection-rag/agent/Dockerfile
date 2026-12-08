# Two images from one build:
#   docker build --target enricher -t cp-fraud-lab/claims-enricher:0.1.0 agent/
#   docker build --target agent    -t cp-fraud-lab/fraud-verdict-agent:0.1.0 agent/
# No local JDK or Maven needed.

ARG FLINK_BASE_IMAGE=confluentinc/cp-flink:2.3.0-cp1-java17
ARG FLINK_AGENTS_VERSION=0.4.0

# ---- build: compile the fat jar, fetch the Flink Agents runtime --------------
# Runs on the BUILD machine's architecture even when cross-building (bundle for
# Intel attendees): Java bytecode is portable, so Maven never runs under emulation.
FROM --platform=$BUILDPLATFORM maven:3.9-eclipse-temurin-17 AS build
ARG FLINK_AGENTS_VERSION
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests
RUN curl -fsSL -o /src/flink-agents-dist.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-agents-dist-flink-2.3/${FLINK_AGENTS_VERSION}/flink-agents-dist-flink-2.3-${FLINK_AGENTS_VERSION}.jar

# ---- stage 2: Async I/O enricher ---------------------------------------------
FROM ${FLINK_BASE_IMAGE} AS enricher
COPY --from=build /src/target/fraud-jobs.jar /opt/flink/usrlib/fraud-jobs.jar

# ---- stage 3: Flink Agents verdict agent -------------------------------------
# The Flink Agents runtime goes in lib/ (the documented deployment). Our classes
# stay in usrlib/; the runtime finds GatewayChatModelConnection through the
# thread context classloader, which Flink points at the user jar.
FROM enricher AS agent
COPY --from=build --chmod=644 /src/flink-agents-dist.jar /opt/flink/lib/flink-agents-dist.jar
