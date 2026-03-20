# ── Stage 1: Build ──────────────────────────────────────────
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app

# Download dependencies in a separate layer so Docker caches them.
# The fat JAR will only be rebuilt when source files change.
COPY pom.xml .
RUN mvn dependency:go-offline -q

COPY src ./src
RUN mvn package -q -DskipTests

# ── Stage 2: Run ────────────────────────────────────────────
# Smaller JRE-only image (~80 MB vs ~500 MB for the Maven image)
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=build /app/target/commit-log-producer-1.0.0.jar producer.jar

ENTRYPOINT ["java", "-jar", "producer.jar"]
# CMD is left empty so --count N passes through from docker compose run
