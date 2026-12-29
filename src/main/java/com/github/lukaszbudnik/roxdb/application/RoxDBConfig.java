package com.github.lukaszbudnik.roxdb.application;

import com.github.lukaszbudnik.roxdb.rocksdb.RoxDBImpl;

public record RoxDBConfig(
    int port,
    String dbPath,
    String tlsCertificatePath,
    String tlsPrivateKeyPath,
    String tlsCertificateChainPath,
    String openTelemetryConfig,
    int queryDefaultLimit,
    int queryMaxLimit) {
  public RoxDBConfig(
      int port,
      String dbPath,
      String tlsCertificatePath,
      String tlsPrivateKeyPath,
      String tlsCertificateChainPath,
      String openTelemetryConfig) {
    this(
        port,
        dbPath,
        tlsCertificatePath,
        tlsPrivateKeyPath,
        tlsCertificateChainPath,
        openTelemetryConfig,
        RoxDBImpl.DEFAULT_QUERY_LIMIT,
        RoxDBImpl.DEFAULT_MAX_QUERY_LIMIT);
  }
}
