package com.github.lukaszbudnik.roxdb.rocksdb;

import java.util.HashMap;
import java.util.Map;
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

  public void update(String tableName, Item item) throws RocksDBException {
    // exclusive read: concurrent updates of the same item wait for each other instead of
    // upgrading shared locks, which can time out on the write
    Item existingItem = read(tableName, item.key(), true);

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

  public void delete(String tableName, Key key) throws RocksDBException {
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    String storageKey = new String(keyBytes, java.nio.charset.StandardCharsets.UTF_8);
    transaction.delete(roxDB.getOrCreateColumnFamily(tableName), keyBytes);
    logger.debug("Transaction {} delete: {}", transaction.getID(), storageKey);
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
