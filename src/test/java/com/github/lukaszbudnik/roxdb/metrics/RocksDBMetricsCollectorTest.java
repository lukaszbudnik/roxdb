package com.github.lukaszbudnik.roxdb.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.rocksdb.HistogramData;
import org.rocksdb.Statistics;

@ExtendWith(MockitoExtension.class)
class RocksDBMetricsCollectorTest {
  @Mock Statistics statistics;
  InMemoryMetricExporter exporter;
  OpenTelemetrySdk openTelemetrySdk;
  Meter meter;
  MetricsConfig metricsConfig;

  @BeforeEach
  void setup() {
    exporter = InMemoryMetricExporter.create();
    metricsConfig = new MetricsConfig("", 1, List.of("BLOCK_CACHE_HIT"), List.of("DB_GET"));
    OtlpMetricsExporterFactory metricsExporterFactory =
        new OtlpMetricsExporterFactory(metricsConfig) {
          @Override
          public MetricExporter createMetricExporter() {
            return exporter;
          }
        };
    meter = metricsExporterFactory.createMeter();
    openTelemetrySdk = metricsExporterFactory.getOpenTelemetrySdk();
  }

  @AfterEach
  void tearDown() {
    if (openTelemetrySdk != null) {
      openTelemetrySdk.close();
    }
  }

  @Test
  void testTickerType() throws InterruptedException {
    MetricsConfigProcessor metricsConfigProcessor = new MetricsConfigProcessor(metricsConfig);

    when(statistics.getTickerCount(eq(metricsConfigProcessor.getTickerTypes().getFirst())))
        .thenReturn(1000L);

    try (RocksDBMetricsCollector collector = new RocksDBMetricsCollector(statistics, meter)) {
      collector.createTickerTypeMetrics(null);
      collector.createTickerTypeMetrics(metricsConfigProcessor.getTickerTypes());

      // metrics are read every 1s, sleep for 1.1s
      Thread.sleep(Duration.ofSeconds(1).plusMillis(100));
    }

    verify(statistics, atLeastOnce())
        .getTickerCount(metricsConfigProcessor.getTickerTypes().getFirst());
  }

  @Test
  void testHistogramTypeUsesSingleJniCallPerScrape() {
    MetricsConfigProcessor metricsConfigProcessor = new MetricsConfigProcessor(metricsConfig);
    // HistogramData(median, p95, p99, average, stdDev, max, count, sum, min)
    HistogramData sample = new HistogramData(1.5, 2.5, 3.5, 2.0, 1.0, 10L, 42L, 20L, 0.5);

    when(statistics.getHistogramData(eq(metricsConfigProcessor.getHistogramTypes().getFirst())))
        .thenReturn(sample);

    try (RocksDBMetricsCollector collector = new RocksDBMetricsCollector(statistics, meter)) {
      collector.createHistogramTypeMetrics(null);
      collector.createHistogramTypeMetrics(metricsConfigProcessor.getHistogramTypes());

      // Flush synchronously via SDK rather than relying on scheduler timing
      openTelemetrySdk
          .getSdkMeterProvider()
          .forceFlush()
          .join(5, java.util.concurrent.TimeUnit.SECONDS);
    }

    // Batch callback must invoke getHistogramData exactly once for all 9 gauges
    verify(statistics, times(1))
        .getHistogramData(metricsConfigProcessor.getHistogramTypes().getFirst());

    Collection<MetricData> exported = exporter.getFinishedMetricItems();
    Map<String, Double> values =
        exported.stream()
            .collect(
                Collectors.toMap(
                    MetricData::getName,
                    md -> md.getDoubleGaugeData().getPoints().iterator().next().getValue(),
                    (a, b) -> b));
    assertEquals(1.5, values.get("db_get_median"), () -> "exported=" + values);
    assertEquals(2.5, values.get("db_get_p95"));
    assertEquals(3.5, values.get("db_get_p99"));
    assertEquals(2.0, values.get("db_get_average"));
    assertEquals(1.0, values.get("db_get_std_dev"));
    assertEquals(10.0, values.get("db_get_max"));
    assertEquals(0.5, values.get("db_get_min"));
    assertEquals(42.0, values.get("db_get_count"));
    assertEquals(20.0, values.get("db_get_sum"));
  }

  @Test
  void otlpExporterFactoryReusesAndExposesOpenTelemetrySdk() {
    OtlpMetricsExporterFactory factory =
        new OtlpMetricsExporterFactory(
            new MetricsConfig("http://localhost:4317", 10, List.of(), List.of())) {
          @Override
          public MetricExporter createMetricExporter() {
            return exporter;
          }
        };
    org.junit.jupiter.api.Assertions.assertNull(factory.getOpenTelemetrySdk());
    Meter created = factory.createMeter();
    OpenTelemetrySdk sdk = factory.getOpenTelemetrySdk();
    org.junit.jupiter.api.Assertions.assertNotNull(created);
    org.junit.jupiter.api.Assertions.assertNotNull(sdk);
    // Subsequent createMeter() calls reuse the same SDK instance
    factory.createMeter();
    org.junit.jupiter.api.Assertions.assertSame(sdk, factory.getOpenTelemetrySdk());
    sdk.close();
  }
}
