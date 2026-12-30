package com.github.lukaszbudnik.roxdb.rocksdb;

import java.util.List;
import java.util.Optional;

public record QueryResult(List<Item> items, Optional<Key> lastEvaluatedKey) {}
