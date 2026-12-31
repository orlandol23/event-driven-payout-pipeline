# syntax=docker/dockerfile:1

# One file, one Maven build, one image per service.
#
#   docker build --target payout-api .
#   docker build --target payout-worker .
#
# docker compose builds both, and BuildKit runs the shared stage once.

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
# Tests are skipped here on purpose: CI runs them against real infrastructure
# before this file is ever built, and a Testcontainers test inside an image build
# has no Docker daemon to talk to. The cache mount keeps the local repository
# between builds, so a source change does not download the internet again.
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests
# Split each jar into layers by how often they change. Dependencies move once a
# month and the application on every commit, so a rebuild ships kilobytes.
RUN for module in payout-api payout-worker; do \
      cp ${module}/target/${module}-*.jar /tmp/application.jar \
      && java -Djarmode=tools -jar /tmp/application.jar extract --layers --destination /layers/${module} \
      || exit 1; \
    done

FROM eclipse-temurin:21-jre-alpine AS runtime
RUN addgroup -S payout && adduser -S payout -G payout
USER payout
WORKDIR /app
# A container's memory limit is not the machine's. Without this the JVM takes a
# quarter of the limit for its heap and leaves the rest unused.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
# Exec form, so the JVM is PID 1 and receives SIGTERM. Under a shell the signal
# stops at the shell and every deploy ends in a SIGKILL mid-settlement.
ENTRYPOINT ["java", "-jar", "application.jar"]

FROM runtime AS payout-api
COPY --from=build /layers/payout-api/dependencies/ ./
COPY --from=build /layers/payout-api/spring-boot-loader/ ./
COPY --from=build /layers/payout-api/snapshot-dependencies/ ./
COPY --from=build /layers/payout-api/application/ ./
EXPOSE 8080

FROM runtime AS payout-worker
COPY --from=build /layers/payout-worker/dependencies/ ./
COPY --from=build /layers/payout-worker/spring-boot-loader/ ./
COPY --from=build /layers/payout-worker/snapshot-dependencies/ ./
COPY --from=build /layers/payout-worker/application/ ./
EXPOSE 8081
