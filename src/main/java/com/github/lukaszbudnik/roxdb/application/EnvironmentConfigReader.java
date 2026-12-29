package com.github.lukaszbudnik.roxdb.application;

import com.github.lukaszbudnik.roxdb.rocksdb.RoxDBImpl;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EnvironmentConfigReader {
  public static final String ENV_PORT = "ROXDB_PORT";
  public static final String ENV_DB_PATH = "ROXDB_DB_PATH";
  public static final String ENV_TLS_PRIVATE_KEY_PATH = "ROXDB_TLS_PRIVATE_KEY_PATH";
  public static final String ENV_TLS_CERTIFICATE_PATH = "ROXDB_TLS_CERTIFICATE_PATH";
  public static final String ENV_TLS_CERTIFICATE_CHAIN_PATH = "ROXDB_TLS_CERTIFICATE_CHAIN_PATH";
  public static final String ENV_OPENTELEMETRY_CONFIG = "ROXDB_OPENTELEMETRY_CONFIG";
  public static final String ENV_QUERY_DEFAULT_LIMIT = "ROXDB_QUERY_DEFAULT_LIMIT";
  public static final String ENV_QUERY_MAX_LIMIT = "ROXDB_QUERY_MAX_LIMIT";

  public static final int DEFAULT_PORT = 50051;
  public static final String DEFAULT_DB_PATH = "/tmp/rocksdb";
  public static final int DEFAULT_QUERY_LIMIT = RoxDBImpl.DEFAULT_QUERY_LIMIT;
  public static final int DEFAULT_QUERY_MAX_LIMIT = RoxDBImpl.DEFAULT_MAX_QUERY_LIMIT;

  private static final Logger logger = LoggerFactory.getLogger(EnvironmentConfigReader.class);

  public RoxDBConfig readConfiguration(Map<String, String> env) {
    int port = DEFAULT_PORT;
    String dbPath = DEFAULT_DB_PATH;

    // Try to get port from environment
    String envPort = env.get(ENV_PORT);
    if (envPort != null && !envPort.isBlank()) {
      try {
        port = Integer.parseInt(envPort);
        logger.info("Using port from environment variable: {}", port);
      } catch (NumberFormatException e) {
        logger.warn(
            "Invalid port number in environment variable {}: '{}'. Using default: {}",
            ENV_PORT,
            envPort,
            DEFAULT_PORT);
      }
    } else {
      logger.info("No port specified in environment. Using default: {}", DEFAULT_PORT);
    }

    // Try to get db path from environment
    String envDbPath = env.get(ENV_DB_PATH);
    if (envDbPath != null && !envDbPath.isBlank()) {
      dbPath = envDbPath;
      logger.info("Using database path from environment variable: {}", dbPath);
    } else {
      logger.info("No database path specified in environment. Using default: {}", DEFAULT_DB_PATH);
    }

    // Try to get TLS_CERTIFICATE_PATH from environment
    String tlsCertificatePath = env.get(ENV_TLS_CERTIFICATE_PATH);
    if (tlsCertificatePath != null && !tlsCertificatePath.isBlank()) {
      logger.info("Using TLS certificate path from environment variable: {}", tlsCertificatePath);
    } else {
      logger.info("No TLS certificate path specified in environment.");
    }

    // Try to get TLS_PRIVATE_KEY_PATH from environment
    String tlsPrivateKeyPath = env.get(ENV_TLS_PRIVATE_KEY_PATH);
    if (tlsPrivateKeyPath != null && !tlsPrivateKeyPath.isBlank()) {
      logger.info("Using TLS private key path from environment variable: {}", tlsPrivateKeyPath);
    } else {
      logger.info("No TLS private key path specified in environment.");
    }

    // Try to get TLS_CERTIFICATE_CHAIN_PATH from environment
    String tlsCertificateChainPath = env.get(ENV_TLS_CERTIFICATE_CHAIN_PATH);
    if (tlsCertificateChainPath != null && !tlsCertificateChainPath.isBlank()) {
      logger.info(
          "Using TLS certificate chain path from environment variable: {}",
          tlsCertificateChainPath);
    } else {
      logger.info("No TLS certificate chain path specified in environment.");
    }

    // Try to get OTLP_ENDPOINT from environment
    String openTelemetryConfig = env.get(ENV_OPENTELEMETRY_CONFIG);
    if (openTelemetryConfig != null && !openTelemetryConfig.isBlank()) {
      logger.info("Using OpenTelemetry config from environment variable: {}", openTelemetryConfig);
    } else {
      logger.info("No OpenTelemetry config specified in environment. OpenTelemetry is disabled.");
    }

    int queryDefaultLimit = readIntEnv(env, ENV_QUERY_DEFAULT_LIMIT, DEFAULT_QUERY_LIMIT);
    int queryMaxLimit = readIntEnv(env, ENV_QUERY_MAX_LIMIT, DEFAULT_QUERY_MAX_LIMIT);

    return new RoxDBConfig(
        port,
        dbPath,
        tlsCertificatePath,
        tlsPrivateKeyPath,
        tlsCertificateChainPath,
        openTelemetryConfig,
        queryDefaultLimit,
        queryMaxLimit);
  }

  private int readIntEnv(Map<String, String> env, String name, int defaultValue) {
    String raw = env.get(name);
    if (raw == null || raw.isBlank()) {
      logger.info("No {} specified in environment. Using default: {}", name, defaultValue);
      return defaultValue;
    }
    try {
      int value = Integer.parseInt(raw.trim());
      logger.info("Using {} from environment variable: {}", name, value);
      return value;
    } catch (NumberFormatException e) {
      logger.warn(
          "Invalid integer value in environment variable {}: '{}'. Using default: {}",
          name,
          raw,
          defaultValue);
      return defaultValue;
    }
  }
}
