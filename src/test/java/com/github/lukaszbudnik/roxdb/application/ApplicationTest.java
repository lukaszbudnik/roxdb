package com.github.lukaszbudnik.roxdb.application;

import static com.github.lukaszbudnik.roxdb.application.EnvironmentConfigReader.*;
import static org.junit.jupiter.api.Assertions.*;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.grpc.health.v1.HealthCheckResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;
import org.slf4j.LoggerFactory;

class ApplicationTest {

  @TempDir Path tempDir;

  @Test
  void shouldInitializeAndShutDownCleanlyWithoutLeakedOtelThreadsOrAssertionErrors()
      throws IOException, RocksDBException, InterruptedException {
    Path metricsConfig = tempDir.resolve("metrics.yaml");
    String metricsConfigContent =
        """
        otlpEndpoint: http://localhost:4317
        interval: 1
        tickers:
         - "BLOCK_CACHE_HIT"
         - "INVALID_TICKER"
        histograms:
         - "*"
        """;

    Path dbPath = tempDir.resolve("rocksdb");
    Files.writeString(metricsConfig, metricsConfigContent);

    Map<String, String> env = new HashMap<>();
    env.put(ENV_PORT, String.valueOf(DEFAULT_PORT + 1));
    env.put(ENV_OPENTELEMETRY_CONFIG, metricsConfig.toString());
    env.put(ENV_DB_PATH, dbPath.toString());

    Logger rootLogger = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    rootLogger.addAppender(appender);
    try {
      Application application = new Application(env);
      application.startApplication();

      RoxDBConfig config = application.getConfig();
      assertEquals(dbPath.toString(), config.dbPath());
      assertEquals(DEFAULT_PORT + 1, config.port());
      assertEquals(
          HealthCheckResponse.ServingStatus.SERVING, application.getServer().getServiceStatus());

      application.stopApplication();

      assertEquals(
          HealthCheckResponse.ServingStatus.NOT_SERVING,
          application.getServer().getServiceStatus());

      // Allow the terminated PeriodicMetricReader thread to exit scheduling teardown
      Thread.sleep(100);
      List<String> leakedReaderThreads =
          Thread.getAllStackTraces().keySet().stream()
              .map(Thread::getName)
              .filter(name -> name.contains("PeriodicMetricReader"))
              .toList();
      assertTrue(
          leakedReaderThreads.isEmpty(),
          () -> "Leaked PeriodicMetricReader threads: " + leakedReaderThreads);

      List<ILoggingEvent> assertionFailures =
          appender.list.stream()
              .filter(e ->
                  e.getThrowableProxy() != null
                      && e.getThrowableProxy().getClassName().contains("AssertionError"))
              .toList();
      assertTrue(
          assertionFailures.isEmpty(),
          () -> "Unexpected AssertionError logs during shutdown: " + assertionFailures);

      assertTrue(
          appender.list.stream()
              .anyMatch(e ->
                  e.getLevel() == Level.WARN
                      && e.getFormattedMessage().contains("INVALID_TICKER")));
    } finally {
      rootLogger.detachAppender(appender);
    }
  }
}
