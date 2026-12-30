package com.github.lukaszbudnik.roxdb.metrics;

import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableDoubleMeasurement;
import java.util.ArrayList;
import java.util.List;
import org.rocksdb.HistogramData;
import org.rocksdb.HistogramType;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;

public class RocksDBMetricsCollector implements AutoCloseable {
  private final Statistics statistics;
  private final Meter meter;
  private final List<AutoCloseable> registrations = new ArrayList<>();

  public RocksDBMetricsCollector(Statistics statistics, Meter meter) {
    this.statistics = statistics;
    this.meter = meter;
  }

  public void createTickerTypeMetrics(List<TickerType> tickerTypes) {
    if (tickerTypes == null || tickerTypes.isEmpty()) {
      return;
    }
    tickerTypes.forEach(this::createGauge);
  }

  private void createGauge(TickerType tickerType) {
    String name = tickerType.name().toLowerCase();
    registrations.add(
        meter
            .gaugeBuilder(name)
            .buildWithCallback(
                measurement -> measurement.record(statistics.getTickerCount(tickerType))));
  }

  public void createHistogramTypeMetrics(List<HistogramType> histogramTypes) {
    if (histogramTypes == null || histogramTypes.isEmpty()) {
      return;
    }
    histogramTypes.forEach(this::createGaugeFromHistogramData);
  }

  private void createGaugeFromHistogramData(HistogramType type) {
    String name = type.name().toLowerCase();
    ObservableDoubleMeasurement median = meter.gaugeBuilder(name + "_median").buildObserver();
    ObservableDoubleMeasurement p95 = meter.gaugeBuilder(name + "_p95").buildObserver();
    ObservableDoubleMeasurement p99 = meter.gaugeBuilder(name + "_p99").buildObserver();
    ObservableDoubleMeasurement average = meter.gaugeBuilder(name + "_average").buildObserver();
    ObservableDoubleMeasurement stdDev = meter.gaugeBuilder(name + "_std_dev").buildObserver();
    ObservableDoubleMeasurement max = meter.gaugeBuilder(name + "_max").buildObserver();
    ObservableDoubleMeasurement min = meter.gaugeBuilder(name + "_min").buildObserver();
    ObservableDoubleMeasurement count = meter.gaugeBuilder(name + "_count").buildObserver();
    ObservableDoubleMeasurement sum = meter.gaugeBuilder(name + "_sum").buildObserver();

    registrations.add(
        meter.batchCallback(
            () -> {
              HistogramData data = statistics.getHistogramData(type);
              median.record(data.getMedian());
              p95.record(data.getPercentile95());
              p99.record(data.getPercentile99());
              average.record(data.getAverage());
              stdDev.record(data.getStandardDeviation());
              max.record(data.getMax());
              min.record(data.getMin());
              count.record(data.getCount());
              sum.record(data.getSum());
            },
            median,
            p95,
            p99,
            average,
            stdDev,
            max,
            min,
            count,
            sum));
  }

  @Override
  public void close() {
    for (AutoCloseable registration : registrations) {
      try {
        registration.close();
      } catch (Exception ignored) {
        // best-effort cleanup of OTel callback registrations
      }
    }
    registrations.clear();
  }
}
