package com.github.lukaszbudnik.roxdb.rocksdb;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.RocksDBException;
import org.rocksdb.Statistics;

public interface RoxDB extends AutoCloseable {
  Statistics getStatistics();

  Optional<ColumnFamilyHandle> getColumnFamily(String tableName);

  ColumnFamilyHandle getOrCreateColumnFamily(String tableName) throws RocksDBException;

  void putItem(String tableName, Item item) throws RocksDBException;

  void putItem(String tableName, Item item, Condition condition) throws RocksDBException;

  void updateItem(String tableName, Item item) throws RocksDBException;

  void updateItem(String tableName, Item item, Condition condition) throws RocksDBException;

  void updateItem(
      String tableName, Item item, Collection<String> removeAttributes, Condition condition)
      throws RocksDBException;

  Item getItem(String tableName, Key key) throws RocksDBException;

  List<BatchGetResult> batchGetItems(List<TableKey> requests) throws RocksDBException;

  List<Key> batchWriteItems(List<BatchWriteOperation> operations) throws RocksDBException;

  List<Item> query(
      String tableName, String partitionKey, int limit, Optional<SortKeyRange> sortKeyRange)
      throws RocksDBException;

  QueryResult query(
      String tableName,
      String partitionKey,
      int limit,
      Optional<SortKeyRange> sortKeyRange,
      boolean reverse)
      throws RocksDBException;

  void deleteItem(String tableName, Key key) throws RocksDBException;

  void deleteItem(String tableName, Key key, Condition condition) throws RocksDBException;

  void deleteByPartition(String tableName, String partitionKey) throws RocksDBException;

  void executeTransaction(TransactionOperations transactionContext) throws RocksDBException;
}
