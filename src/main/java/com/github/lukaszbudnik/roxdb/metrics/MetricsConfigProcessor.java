package com.github.lukaszbudnik.roxdb.metrics;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import org.rocksdb.HistogramType;
import org.rocksdb.TickerType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MetricsConfigProcessor {
  private static final Logger logger = LoggerFactory.getLogger(MetricsConfigProcessor.class);
  private final MetricsConfig config;

  public MetricsConfigProcessor(MetricsConfig config) {
    this.config = config;
  }

  public List<TickerType> getTickerTypes() {
    if (config == null || config.tickers() == null || config.tickers().isEmpty()) {
      return List.of();
    }
    if (config.tickers().stream().anyMatch("*"::equals)) {
      config.tickers().stream().filter(t -> !"*".equals(t)).forEach(this::parseTickerType);
      return Arrays.asList(TickerType.values());
    }
    return config.tickers().stream().map(this::parseTickerType).filter(Objects::nonNull).toList();
  }

  private TickerType parseTickerType(String ticker) {
    if (ticker == null || ticker.isBlank()) {
      logger.warn("Ignoring blank RocksDB ticker name in metrics config");
      return null;
    }
    try {
      return TickerType.valueOf(ticker.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      logger.warn("Unrecognized RocksDB TickerType in metrics config: '{}'", ticker);
      return null;
    }
  }

  public List<HistogramType> getHistogramTypes() {
    if (config == null || config.histograms() == null || config.histograms().isEmpty()) {
      return List.of();
    }
    if (config.histograms().stream().anyMatch("*"::equals)) {
      config.histograms().stream().filter(h -> !"*".equals(h)).forEach(this::parseHistogramType);
      return Arrays.asList(HistogramType.values());
    }
    return config.histograms().stream()
        .map(this::parseHistogramType)
        .filter(Objects::nonNull)
        .toList();
  }

  private HistogramType parseHistogramType(String histogram) {
    if (histogram == null || histogram.isBlank()) {
      logger.warn("Ignoring blank RocksDB histogram name in metrics config");
      return null;
    }
    try {
      return HistogramType.valueOf(histogram.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      logger.warn("Unrecognized RocksDB HistogramType in metrics config: '{}'", histogram);
      return null;
    }
  }
}
