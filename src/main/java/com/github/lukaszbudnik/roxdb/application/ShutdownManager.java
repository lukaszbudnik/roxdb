package com.github.lukaszbudnik.roxdb.application;

import com.github.lukaszbudnik.roxdb.grpc.RoxDBServer;
import com.github.lukaszbudnik.roxdb.metrics.RocksDBMetricsCollector;
import com.github.lukaszbudnik.roxdb.rocksdb.RoxDB;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ShutdownManager {
  private final Logger logger = LoggerFactory.getLogger(ShutdownManager.class);
  private final Thread shutdownHook;
  private final RoxDBServer server;
  private final RoxDB roxDB;
  private final MetricExporter metricExporter;
  private final RocksDBMetricsCollector metricsCollector;
  private final OpenTelemetrySdk openTelemetrySdk;

  public ShutdownManager(RoxDBServer server, RoxDB roxDB, MetricExporter metricExporter) {
    this(server, roxDB, metricExporter, null, null);
  }

  public ShutdownManager(
      RoxDBServer server,
      RoxDB roxDB,
      MetricExporter metricExporter,
      RocksDBMetricsCollector metricsCollector,
      OpenTelemetrySdk openTelemetrySdk) {
    this.server = server;
    this.roxDB = roxDB;
    this.metricExporter = metricExporter;
    this.metricsCollector = metricsCollector;
    this.openTelemetrySdk = openTelemetrySdk;
    this.shutdownHook = createShutdownHook();
  }

  private Thread createShutdownHook() {
    return new Thread(this::performShutdown);
  }

  void performShutdown() {
    logger.info("Shutting down server");
    try {
      server.stop();
    } catch (InterruptedException e) {
      logger.error("Error during server shutdown", e);
    }

    // Unregister OTel Statistics callbacks and stop the SDK reader strictly BEFORE closing RoxDB
    // so the native org.rocksdb.Statistics handle can never be accessed after free.
    if (metricsCollector != null) {
      try {
        metricsCollector.close();
      } catch (Exception e) {
        logger.error("Error closing RocksDB metrics collector", e);
      }
    }

    boolean sdkClosed = false;
    if (openTelemetrySdk != null) {
      try {
        openTelemetrySdk.close();
        sdkClosed = true;
      } catch (Exception e) {
        logger.error("Error closing OpenTelemetry SDK", e);
      }
    }

    // PeriodicMetricReader.shutdown() already shuts down its exporter; shut it down directly
    // only when no SDK owns it or if closing the SDK failed.
    if (metricExporter != null && !sdkClosed) {
      try {
        metricExporter.shutdown();
      } catch (Exception e) {
        logger.error("Error closing metric exporter", e);
      }
    }

    try {
      roxDB.close();
    } catch (Exception e) {
      logger.error("Error closing RocksDB instance", e);
    }
  }

  public void register() {
    Runtime.getRuntime().addShutdownHook(shutdownHook);
  }

  public void unregister() {
    try {
      Runtime.getRuntime().removeShutdownHook(shutdownHook);
    } catch (IllegalStateException ignored) {
      // JVM shutdown is already in progress
    }
  }
}
