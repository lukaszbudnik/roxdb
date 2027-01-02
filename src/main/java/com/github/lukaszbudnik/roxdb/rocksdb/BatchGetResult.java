package com.github.lukaszbudnik.roxdb.rocksdb;

public record BatchGetResult(String tableName, Key key, Item item) {}
