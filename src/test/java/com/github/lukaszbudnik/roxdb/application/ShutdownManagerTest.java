package com.github.lukaszbudnik.roxdb.application;

import static org.mockito.Mockito.*;

import com.github.lukaszbudnik.roxdb.grpc.RoxDBServer;
import com.github.lukaszbudnik.roxdb.metrics.RocksDBMetricsCollector;
import com.github.lukaszbudnik.roxdb.rocksdb.RoxDB;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class ShutdownManagerTest {

  @Mock private RoxDBServer mockServer;

  @Mock private RoxDB mockRoxDB;

  @Mock private MetricExporter metricExporter;

  @Mock private RocksDBMetricsCollector mockCollector;

  @Mock private OpenTelemetrySdk mockSdk;

  private ShutdownManager shutdownManager;

  @BeforeEach
  public void setUp() {
    shutdownManager = new ShutdownManager(mockServer, mockRoxDB, metricExporter);
  }

  @Test
  public void testNormalShutdown() throws Exception {
    shutdownManager.performShutdown();

    // When no SDK is present, exporter shuts down strictly before RoxDB closes
    InOrder order = inOrder(mockServer, metricExporter, mockRoxDB);
    order.verify(mockServer).stop();
    order.verify(metricExporter).shutdown();
    order.verify(mockRoxDB).close();
  }

  @Test
  public void testServerShutdownException() throws Exception {
    doThrow(new InterruptedException("Server shutdown failed")).when(mockServer).stop();

    shutdownManager.performShutdown();

    verify(mockRoxDB).close();
  }

  @Test
  public void testRoxDBCloseException() throws Exception {
    doThrow(new RuntimeException("Database close failed")).when(mockRoxDB).close();

    shutdownManager.performShutdown();

    verify(mockServer).stop();
  }

  @Test
  public void testBothComponentsThrowExceptions() throws Exception {
    doThrow(new InterruptedException("Server shutdown failed")).when(mockServer).stop();
    doThrow(new RuntimeException("Database close failed")).when(mockRoxDB).close();

    shutdownManager.performShutdown();
  }

  @Test
  public void testShutdownHookRegistration() {
    Runtime runtime = mock(Runtime.class);

    ShutdownManager manager =
        new ShutdownManager(mockServer, mockRoxDB, metricExporter) {
          @Override
          public void register() {
            runtime.addShutdownHook(new Thread(this::performShutdown));
          }
        };

    manager.register();

    verify(runtime).addShutdownHook(any(Thread.class));
  }

  @Test
  public void testOpenTelemetrySdkAndCollectorClosedStrictlyBeforeRoxDb() throws Exception {
    ShutdownManager manager =
        new ShutdownManager(mockServer, mockRoxDB, metricExporter, mockCollector, mockSdk);

    manager.performShutdown();

    InOrder order = inOrder(mockServer, mockCollector, mockSdk, mockRoxDB);
    order.verify(mockServer).stop();
    order.verify(mockCollector).close();
    order.verify(mockSdk).close();
    order.verify(mockRoxDB).close();
    // PeriodicMetricReader.shutdown() owns exporter shutdown when SDK closes cleanly
    verify(metricExporter, never()).shutdown();
  }

  @Test
  public void testCollectorAndSdkCloseExceptionsFallBackToExporterAndStillCloseRoxDb()
      throws Exception {
    doThrow(new RuntimeException("collector close failed")).when(mockCollector).close();
    doThrow(new RuntimeException("sdk close failed")).when(mockSdk).close();
    ShutdownManager manager =
        new ShutdownManager(mockServer, mockRoxDB, metricExporter, mockCollector, mockSdk);

    manager.performShutdown();

    InOrder order = inOrder(mockServer, mockCollector, mockSdk, metricExporter, mockRoxDB);
    order.verify(mockServer).stop();
    order.verify(mockCollector).close();
    order.verify(mockSdk).close();
    order.verify(metricExporter).shutdown();
    order.verify(mockRoxDB).close();
  }
}
