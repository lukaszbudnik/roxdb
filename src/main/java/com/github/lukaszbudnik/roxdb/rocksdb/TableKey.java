package com.github.lukaszbudnik.roxdb.rocksdb;

import java.util.Objects;

public record TableKey(String tableName, Key key) {
  public TableKey {
    Objects.requireNonNull(tableName, "Batch get table name cannot be null");
    Objects.requireNonNull(key, "Batch get key cannot be null");
  }
}
