# Stage 1: Build the Linux shadow JAR natively on the build host architecture
FROM --platform=$BUILDPLATFORM ghcr.io/bell-sw/liberica-openjdk-debian:21 AS builder

ARG ROXDB_VERSION=1.0-SNAPSHOT

WORKDIR /build

COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle ./gradle
RUN sed -i 's/\r$//' gradlew && chmod +x gradlew && ./gradlew --version --no-daemon

COPY src ./src
RUN ./gradlew shadowJar --no-daemon -ProcksdbClassifier=linux64 -Pversion=${ROXDB_VERSION} && \
    cp "build/libs/roxdb-${ROXDB_VERSION}-all.jar" /build/roxdb.jar

# Stage 2: Minimal BellSoft Liberica OpenJRE 21 (Debian) runtime image
FROM ghcr.io/bell-sw/liberica-openjre-debian:21

RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get upgrade -y && \
    rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Add a non-root user for security and set directory ownership before copying the JAR
RUN useradd -r -s /bin/false appuser && chown -R appuser:appuser /app

# Copy the built Linux shadow JAR
COPY --from=builder --chown=appuser:appuser /build/roxdb.jar roxdb.jar

# Set environment variables
ENV ROXDB_DB_PATH=/tmp/rocksdb
ENV JAVA_OPTS="-Xms512m -Xmx512m"

# Expose the application port
EXPOSE 50051

# Switch to non-root user
USER appuser

# Exec Java directly as PID 1 so SIGTERM reaches ShutdownManager and JAVA_OPTS are applied
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar roxdb.jar"]
