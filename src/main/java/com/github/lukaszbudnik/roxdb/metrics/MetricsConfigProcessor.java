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
    return config == null
        ? List.of()
        : resolveTypes(config.tickers(), TickerType.class, "ticker", "TickerType");
  }

  public List<HistogramType> getHistogramTypes() {
    return config == null
        ? List.of()
        : resolveTypes(config.histograms(), HistogramType.class, "histogram", "HistogramType");
  }

  private <E extends Enum<E>> List<E> resolveTypes(
      List<String> rawNames, Class<E> enumType, String label, String enumLabel) {
    if (rawNames == null || rawNames.isEmpty()) {
      return List.of();
    }
    boolean wildcard = rawNames.stream().anyMatch(n -> n != null && "*".equals(n.trim()));
    if (wildcard) {
      rawNames.stream()
          .filter(n -> n == null || !"*".equals(n.trim()))
          .forEach(n -> parseEnum(n, enumType, label, enumLabel));
      return Arrays.asList(enumType.getEnumConstants());
    }
    return rawNames.stream()
        .map(n -> parseEnum(n, enumType, label, enumLabel))
        .filter(Objects::nonNull)
        .toList();
  }

  private <E extends Enum<E>> E parseEnum(
      String rawName, Class<E> enumType, String label, String enumLabel) {
    if (rawName == null || rawName.isBlank()) {
      logger.warn("Ignoring blank RocksDB {} name in metrics config", label);
      return null;
    }
    try {
      return Enum.valueOf(enumType, rawName.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      logger.warn("Unrecognized RocksDB {} in metrics config: '{}'", enumLabel, rawName);
      return null;
    }
  }
}
