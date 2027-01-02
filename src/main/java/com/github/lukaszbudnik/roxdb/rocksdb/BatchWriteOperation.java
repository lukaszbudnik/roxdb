package com.github.lukaszbudnik.roxdb.rocksdb;

public sealed interface BatchWriteOperation
    permits BatchWriteOperation.Put, BatchWriteOperation.Delete {
  record Put(String tableName, Item item) implements BatchWriteOperation {}

  record Delete(String tableName, Key key) implements BatchWriteOperation {}
}
