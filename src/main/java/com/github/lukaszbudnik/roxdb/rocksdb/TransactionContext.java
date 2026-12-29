package com.github.lukaszbudnik.roxdb.rocksdb;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import com.github.lukaszbudnik.roxdb.condition.ConditionExpressionEvaluator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDBException;
import org.rocksdb.Transaction;
import org.slf4j.Logger;

public class TransactionContext {
  private final Logger logger = org.slf4j.LoggerFactory.getLogger(TransactionContext.class);
  private final Transaction transaction;
  private final RoxDB roxDB;

  public TransactionContext(RoxDB roxDB, Transaction transaction) {
    this.transaction = transaction;
    this.roxDB = roxDB;
  }

  public void put(String tableName, Item item) throws RocksDBException {
    byte[] key = SerDeUtils.serializeKey(item.key());
    byte[] value = SerDeUtils.serializeAttributes(item);
    transaction.put(roxDB.getOrCreateColumnFamily(tableName), key, value);
    String storageKey = new String(key, java.nio.charset.StandardCharsets.UTF_8);
    logger.debug("Transaction {} put: {}", transaction.getID(), storageKey);
  }

  public void put(String tableName, Item item, Condition condition) throws RocksDBException {
    if (condition == null) {
      put(tableName, item);
      return;
    }
    validateCondition(condition);
    Item existingItem = read(tableName, item.key(), true);
    checkCondition(tableName, item.key(), condition, existingItem);
    put(tableName, item);
  }

  public void update(String tableName, Item item) throws RocksDBException {
    // exclusive read: concurrent updates of the same item wait for each other instead of
    // upgrading shared locks, which can time out on the write
    Item existingItem = read(tableName, item.key(), true);
    mergeAndPut(tableName, item, existingItem);
  }

  public void update(String tableName, Item item, Condition condition) throws RocksDBException {
    if (condition == null) {
      update(tableName, item);
      return;
    }
    validateCondition(condition);
    Item existingItem = read(tableName, item.key(), true);
    checkCondition(tableName, item.key(), condition, existingItem);
    mergeAndPut(tableName, item, existingItem);
  }

  public void delete(String tableName, Key key) throws RocksDBException {
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    String storageKey = new String(keyBytes, java.nio.charset.StandardCharsets.UTF_8);
    transaction.delete(roxDB.getOrCreateColumnFamily(tableName), keyBytes);
    logger.debug("Transaction {} delete: {}", transaction.getID(), storageKey);
  }

  public void delete(String tableName, Key key, Condition condition) throws RocksDBException {
    if (condition == null) {
      delete(tableName, key);
      return;
    }
    validateCondition(condition);
    Item existingItem = read(tableName, key, true);
    checkCondition(tableName, key, condition, existingItem);
    delete(tableName, key);
  }

  private void mergeAndPut(String tableName, Item item, Item existingItem) throws RocksDBException {
    if (existingItem == null) {
      // If item doesn't exist, perform a put operation
      put(tableName, item);
      return;
    }

    // Merge existing and new attributes
    Map<String, Object> mergedAttributes = new HashMap<>(existingItem.attributes());
    mergedAttributes.putAll(item.attributes());

    // Create new item with merged attributes
    Item updatedItem = new Item(item.key(), mergedAttributes);

    put(tableName, updatedItem);
  }

  static void validateCondition(Condition condition) {
    List<ValidationResult> errors =
        ConditionExpressionEvaluator.validate(Optional.of(condition.expression()), false);
    if (!errors.isEmpty()) {
      throw new IllegalArgumentException(errors.get(0).errorMessage());
    }
  }

  private static void checkCondition(
      String tableName, Key key, Condition condition, Item existingItem) {
    if (!ConditionExpressionEvaluator.evaluate(condition, existingItem)) {
      throw new ConditionCheckFailedException(tableName, key, condition.expression());
    }
  }

  // get operation
  public Item get(String tableName, Key key) throws RocksDBException {
    return read(tableName, key, false);
  }

  private Item read(String tableName, Key key, boolean exclusive) throws RocksDBException {
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    String storageKey = new String(keyBytes, java.nio.charset.StandardCharsets.UTF_8);
    byte[] value;
    try (ReadOptions readOptions = new ReadOptions()) {
      value =
          transaction.getForUpdate(
              readOptions, roxDB.getOrCreateColumnFamily(tableName), keyBytes, exclusive);
    }

    if (value == null) {
      logger.debug("Transaction {} item not found: {}", transaction.getID(), storageKey);
      return null;
    }

    // Convert bytes to Map
    Map<String, Object> attributes = SerDeUtils.deserializeAttributes(value);
    Item item = new Item(key, attributes);
    logger.debug("Transaction {} item found: {}", transaction.getID(), storageKey);
    return item;
  }
}
