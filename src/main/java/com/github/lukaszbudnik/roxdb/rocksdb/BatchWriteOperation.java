package com.github.lukaszbudnik.roxdb.rocksdb;

import java.util.Objects;

public sealed interface BatchWriteOperation
    permits BatchWriteOperation.Put, BatchWriteOperation.Delete {
  record Put(String tableName, Item item) implements BatchWriteOperation {
    public Put {
      Objects.requireNonNull(tableName, "Batch write put table name cannot be null");
      Objects.requireNonNull(item, "Batch write put item cannot be null");
      Objects.requireNonNull(item.key(), "Batch write put key cannot be null");
    }
  }

  record Delete(String tableName, Key key) implements BatchWriteOperation {
    public Delete {
      Objects.requireNonNull(tableName, "Batch write delete table name cannot be null");
      Objects.requireNonNull(key, "Batch write delete key cannot be null");
    }
  }
}
