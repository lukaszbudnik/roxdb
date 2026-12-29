package com.github.lukaszbudnik.roxdb.condition;

import com.github.lukaszbudnik.roxdb.rocksdb.Key;

public class ConditionCheckFailedException extends RuntimeException {
  private final String tableName;
  private final Key key;
  private final String conditionExpression;

  public ConditionCheckFailedException(String tableName, Key key, String conditionExpression) {
    super(
        String.format(
            "Conditional check failed for table '%s', key (%s, %s): %s",
            tableName, key.partitionKey(), key.sortKey(), conditionExpression));
    this.tableName = tableName;
    this.key = key;
    this.conditionExpression = conditionExpression;
  }

  public String tableName() {
    return tableName;
  }

  public Key key() {
    return key;
  }

  public String conditionExpression() {
    return conditionExpression;
  }
}
