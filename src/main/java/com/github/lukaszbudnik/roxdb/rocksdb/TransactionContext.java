package com.github.lukaszbudnik.roxdb.rocksdb;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import com.github.lukaszbudnik.roxdb.condition.ConditionExpressionEvaluator;
import com.github.lukaszbudnik.roxdb.condition.ConditionExpressionEvaluator.CompiledExpression;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.rocksdb.ColumnFamilyHandle;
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
    ColumnFamilyHandle cfHandle = roxDB.getOrCreateColumnFamily(tableName);
    byte[] keyBytes = SerDeUtils.serializeKey(item.key());
    putRaw(cfHandle, keyBytes, item);
  }

  public void put(String tableName, Item item, Condition condition) throws RocksDBException {
    if (condition == null) {
      put(tableName, item);
      return;
    }
    put(tableName, item, condition, ConditionExpressionEvaluator.compile(condition));
  }

  void put(String tableName, Item item, Condition condition, CompiledExpression compiled)
      throws RocksDBException {
    ColumnFamilyHandle cfHandle = roxDB.getOrCreateColumnFamily(tableName);
    byte[] keyBytes = SerDeUtils.serializeKey(item.key());
    Item existingItem = readForCondition(cfHandle, keyBytes, item.key(), compiled);
    checkCondition(tableName, item.key(), condition, compiled, existingItem);
    putRaw(cfHandle, keyBytes, item);
  }

  public void update(String tableName, Item item) throws RocksDBException {
    update(tableName, item, List.of(), null);
  }

  public void update(String tableName, Item item, Condition condition) throws RocksDBException {
    update(tableName, item, List.of(), condition);
  }

  public void update(
      String tableName, Item item, Collection<String> removeAttributes, Condition condition)
      throws RocksDBException {
    Collection<String> removals = removeAttributes == null ? List.of() : removeAttributes;
    requireValidRemoveAttributes(item.attributes(), removals);
    CompiledExpression compiled =
        condition == null ? null : ConditionExpressionEvaluator.compile(condition);
    updateValidated(tableName, item, removals, condition, compiled);
  }

  void update(
      String tableName,
      Item item,
      Collection<String> removeAttributes,
      Condition condition,
      CompiledExpression compiled)
      throws RocksDBException {
    Collection<String> removals = removeAttributes == null ? List.of() : removeAttributes;
    requireValidRemoveAttributes(item.attributes(), removals);
    updateValidated(tableName, item, removals, condition, compiled);
  }

  void updateValidated(
      String tableName,
      Item item,
      Collection<String> removeAttributes,
      Condition condition,
      CompiledExpression compiled)
      throws RocksDBException {
    // exclusive read: concurrent updates of the same item wait for each other instead of
    // upgrading shared locks, which can time out on the write
    ColumnFamilyHandle cfHandle = roxDB.getOrCreateColumnFamily(tableName);
    byte[] keyBytes = SerDeUtils.serializeKey(item.key());
    Item existingItem = readRaw(cfHandle, keyBytes, item.key(), true);
    if (condition != null) {
      checkCondition(tableName, item.key(), condition, compiled, existingItem);
    }
    mergeAndPut(cfHandle, keyBytes, item, removeAttributes, existingItem);
  }

  public static List<ValidationResult> validateRemoveAttributes(
      java.util.Set<String> updatedAttributes, Collection<String> removeAttributes) {
    if (removeAttributes == null || removeAttributes.isEmpty()) {
      return List.of();
    }
    List<ValidationResult> errors = null;
    for (String attr : removeAttributes) {
      String message = null;
      if (attr == null || attr.isEmpty()) {
        message = "Attribute name in remove_attributes cannot be empty";
      } else if (updatedAttributes != null && updatedAttributes.contains(attr)) {
        message = "Cannot update and remove the same attribute in one UpdateItem: " + attr;
      }
      if (message != null) {
        if (errors == null) {
          errors = new java.util.ArrayList<>();
        }
        errors.add(new ValidationResult(false, message));
      }
    }
    return errors == null ? List.of() : errors;
  }

  static void requireValidRemoveAttributes(
      Map<String, Object> attributes, Collection<String> removeAttributes) {
    List<ValidationResult> errors =
        validateRemoveAttributes(attributes == null ? null : attributes.keySet(), removeAttributes);
    if (!errors.isEmpty()) {
      throw new IllegalArgumentException(errors.getFirst().errorMessage());
    }
  }

  public void delete(String tableName, Key key) throws RocksDBException {
    ColumnFamilyHandle cfHandle = roxDB.getOrCreateColumnFamily(tableName);
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    deleteRaw(cfHandle, keyBytes);
  }

  public void delete(String tableName, Key key, Condition condition) throws RocksDBException {
    if (condition == null) {
      delete(tableName, key);
      return;
    }
    delete(tableName, key, condition, ConditionExpressionEvaluator.compile(condition));
  }

  void delete(String tableName, Key key, Condition condition, CompiledExpression compiled)
      throws RocksDBException {
    ColumnFamilyHandle cfHandle = roxDB.getOrCreateColumnFamily(tableName);
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    Item existingItem = readForCondition(cfHandle, keyBytes, key, compiled);
    checkCondition(tableName, key, condition, compiled, existingItem);
    deleteRaw(cfHandle, keyBytes);
  }

  // get operation (shared lock for read-only transactions)
  public Item get(String tableName, Key key) throws RocksDBException {
    return get(tableName, key, false);
  }

  // get operation with explicit lock mode (pass exclusive = true before updating the item)
  public Item get(String tableName, Key key, boolean exclusive) throws RocksDBException {
    ColumnFamilyHandle cfHandle = roxDB.getOrCreateColumnFamily(tableName);
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    return readRaw(cfHandle, keyBytes, key, exclusive);
  }

  // exclusive read for read-modify-write transactions, avoiding shared-to-exclusive lock upgrades
  public Item getForUpdate(String tableName, Key key) throws RocksDBException {
    return get(tableName, key, true);
  }

  private void putRaw(ColumnFamilyHandle cfHandle, byte[] keyBytes, Item item)
      throws RocksDBException {
    byte[] value = SerDeUtils.serializeAttributes(item);
    transaction.put(cfHandle, keyBytes, value);
    if (logger.isDebugEnabled()) {
      logger.debug(
          "Transaction {} put: {}",
          transaction.getID(),
          new String(keyBytes, StandardCharsets.UTF_8));
    }
  }

  private void deleteRaw(ColumnFamilyHandle cfHandle, byte[] keyBytes) throws RocksDBException {
    transaction.delete(cfHandle, keyBytes);
    if (logger.isDebugEnabled()) {
      logger.debug(
          "Transaction {} delete: {}",
          transaction.getID(),
          new String(keyBytes, StandardCharsets.UTF_8));
    }
  }

  private void mergeAndPut(
      ColumnFamilyHandle cfHandle,
      byte[] keyBytes,
      Item item,
      Collection<String> removeAttributes,
      Item existingItem)
      throws RocksDBException {
    Map<String, Object> mergedAttributes =
        existingItem == null ? new HashMap<>() : new HashMap<>(existingItem.attributes());
    mergedAttributes.putAll(item.attributes());
    for (String attr : removeAttributes) {
      mergedAttributes.remove(attr);
    }
    putRaw(cfHandle, keyBytes, new Item(item.key(), mergedAttributes));
  }

  private Item readForCondition(
      ColumnFamilyHandle cfHandle, byte[] keyBytes, Key key, CompiledExpression compiled)
      throws RocksDBException {
    if (compiled.needsItemAttributes()) {
      return readRaw(cfHandle, keyBytes, key, true);
    }
    // Existence-only conditions (e.g. item_exists / item_not_exists) skip Kryo deserialization
    byte[] value;
    try (ReadOptions readOptions = new ReadOptions()) {
      value = transaction.getForUpdate(readOptions, cfHandle, keyBytes, true);
    }
    return value == null ? null : new Item(key, Map.of());
  }

  private Item readRaw(ColumnFamilyHandle cfHandle, byte[] keyBytes, Key key, boolean exclusive)
      throws RocksDBException {
    byte[] value;
    try (ReadOptions readOptions = new ReadOptions()) {
      value = transaction.getForUpdate(readOptions, cfHandle, keyBytes, exclusive);
    }

    if (value == null) {
      if (logger.isDebugEnabled()) {
        logger.debug(
            "Transaction {} item not found: {}",
            transaction.getID(),
            new String(keyBytes, StandardCharsets.UTF_8));
      }
      return null;
    }

    // Convert bytes to Map
    Map<String, Object> attributes = SerDeUtils.deserializeAttributes(value);
    Item item = new Item(key, attributes);
    if (logger.isDebugEnabled()) {
      logger.debug(
          "Transaction {} item found: {}",
          transaction.getID(),
          new String(keyBytes, StandardCharsets.UTF_8));
    }
    return item;
  }

  private static void checkCondition(
      String tableName,
      Key key,
      Condition condition,
      CompiledExpression compiled,
      Item existingItem) {
    if (!compiled.evaluate(condition.parameters(), existingItem)) {
      throw new ConditionCheckFailedException(tableName, key, condition.expression());
    }
  }
}
