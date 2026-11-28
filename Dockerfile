# Use BellSoft Liberica OpenJRE 21 (Debian) as the base image
FROM ghcr.io/bell-sw/liberica-openjre-debian:21

# Define build argument for JAR version
ARG ROXDB_VERSION=1.0-SNAPSHOT

RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get upgrade -y && \
    rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Add a non-root user for security
RUN useradd -r -s /bin/false appuser

# Copy the JAR file
COPY build/libs/roxdb-${ROXDB_VERSION}-all.jar roxdb.jar

# Set ownership of the application files
RUN chown -R appuser:appuser /app

# Set environment variables
ENV ROXDB_DB_PATH=/tmp/rocksdb
ENV JAVA_OPTS="-Xms512m -Xmx512m"

# Expose the application port
EXPOSE 50051

# Switch to non-root user
USER appuser

# Start the application
ENTRYPOINT ["sh", "-c", "java -jar roxdb.jar"]
