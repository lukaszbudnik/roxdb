package com.github.lukaszbudnik.roxdb.rocksdb;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import com.github.lukaszbudnik.roxdb.condition.ConditionExpressionEvaluator;
import com.github.lukaszbudnik.roxdb.condition.ConditionExpressionEvaluator.CompiledExpression;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.rocksdb.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RoxDBImpl implements RoxDB {
  public static final char PARTITION_SORT_KEY_SEPARATOR = '\u001F';
  public static final int DEFAULT_QUERY_LIMIT = 100;
  public static final int DEFAULT_MAX_QUERY_LIMIT = 1000;
  private static final long TRANSACTION_LOCK_TIMEOUT_MS = 5000L;
  private static final Logger logger = LoggerFactory.getLogger(RoxDBImpl.class);

  static {
    RocksDB.loadLibrary();
  }

  private final String dbPath;
  private final int defaultQueryLimit;
  private final int maxQueryLimit;
  private final TransactionDB db;
  private final Map<String, ColumnFamilyHandle> columnFamilies;
  private final DBOptions dbOptions;
  private final TransactionDBOptions transactionDbOptions;
  private final WriteOptions transactionWriteOptions;
  private final TransactionOptions transactionOptions;
  // guards column family creation and close(); the database owns and closes its handles
  private final Object columnFamilyLock = new Object();
  private final Statistics statistics;
  private volatile boolean closed;

  public RoxDBImpl(String dbPath) throws RocksDBException {
    this(dbPath, DEFAULT_QUERY_LIMIT, DEFAULT_MAX_QUERY_LIMIT);
  }

  public RoxDBImpl(String dbPath, int defaultQueryLimit, int maxQueryLimit)
      throws RocksDBException {
    if (defaultQueryLimit <= 0) {
      throw new IllegalArgumentException("Query default limit must be positive");
    }
    if (maxQueryLimit <= 0) {
      throw new IllegalArgumentException("Query max limit must be positive");
    }
    if (defaultQueryLimit > maxQueryLimit) {
      throw new IllegalArgumentException("Query default limit cannot exceed query max limit");
    }

    logger.info("Initializing RocksDB instance at {}", dbPath);

    this.dbPath = dbPath;
    this.defaultQueryLimit = defaultQueryLimit;
    this.maxQueryLimit = maxQueryLimit;
    this.columnFamilies = new ConcurrentHashMap<>();

    Statistics stats = null;
    DBOptions openedDbOptions = null;
    TransactionDBOptions openedTxDbOptions = null;
    WriteOptions openedTxWriteOptions = null;
    TransactionOptions openedTxOptions = null;
    TransactionDB openedDb = null;
    try {
      stats = new Statistics();
      openedDbOptions =
          new DBOptions()
              .setCreateIfMissing(true)
              .setCreateMissingColumnFamilies(true)
              .setStatistics(stats);
      openedTxDbOptions =
          new TransactionDBOptions().setTransactionLockTimeout(TRANSACTION_LOCK_TIMEOUT_MS);
      openedTxWriteOptions = new WriteOptions();
      openedTxOptions = new TransactionOptions().setDeadlockDetect(true);

      // Get list of existing column families
      List<byte[]> existingCFs;
      try (Options listOptions = new Options()) {
        existingCFs = RocksDB.listColumnFamilies(listOptions, dbPath);
      }

      try (ColumnFamilyOptions cfOptions = new ColumnFamilyOptions()) {
        // Prepare column family descriptors
        List<ColumnFamilyDescriptor> columnFamilyDescriptors = new ArrayList<>();
        // Always add default column family
        columnFamilyDescriptors.add(
            new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions));

        // Add existing column families
        for (byte[] cf : existingCFs) {
          if (!Arrays.equals(cf, RocksDB.DEFAULT_COLUMN_FAMILY)) {
            columnFamilyDescriptors.add(new ColumnFamilyDescriptor(cf, cfOptions));
          }
        }

        // Open DB with column families; the database owns the returned handles
        List<ColumnFamilyHandle> openedHandles = new ArrayList<>();
        openedDb =
            TransactionDB.open(
                openedDbOptions, openedTxDbOptions, dbPath, columnFamilyDescriptors, openedHandles);

        // Map column family handles
        for (int i = 0; i < openedHandles.size(); i++) {
          String cfName =
              new String(columnFamilyDescriptors.get(i).getName(), StandardCharsets.UTF_8);
          columnFamilies.put(cfName, openedHandles.get(i));
        }
      }
    } catch (Throwable t) {
      closeQuietly(openedDb, t);
      closeQuietly(openedTxOptions, t);
      closeQuietly(openedTxWriteOptions, t);
      closeQuietly(openedTxDbOptions, t);
      closeQuietly(openedDbOptions, t);
      closeQuietly(stats, t);
      throw t;
    }

    this.statistics = stats;
    this.dbOptions = openedDbOptions;
    this.transactionDbOptions = openedTxDbOptions;
    this.transactionWriteOptions = openedTxWriteOptions;
    this.transactionOptions = openedTxOptions;
    this.db = openedDb;

    logger.info("RocksDB instance initialized");
  }

  private static void closeQuietly(AbstractImmutableNativeReference resource, Throwable primary) {
    if (resource == null) {
      return;
    }
    try {
      resource.close();
    } catch (Throwable closeEx) {
      if (primary != null) {
        primary.addSuppressed(closeEx);
      } else {
        throw closeEx;
      }
    }
  }

  List<AbstractImmutableNativeReference> nativeResourcesForTest() {
    return List.of(
        dbOptions, transactionDbOptions, transactionWriteOptions, transactionOptions, statistics);
  }

  @Override
  public Statistics getStatistics() {
    return statistics;
  }

  @Override
  public Optional<ColumnFamilyHandle> getColumnFamily(String tableName) {
    ColumnFamilyHandle cfHandle = columnFamilies.get(tableName);
    ensureOpen();
    return Optional.ofNullable(cfHandle);
  }

  @Override
  public ColumnFamilyHandle getOrCreateColumnFamily(String tableName) throws RocksDBException {
    ColumnFamilyHandle existing = columnFamilies.get(tableName);
    if (existing != null) {
      ensureOpen();
      return existing;
    }
    synchronized (columnFamilyLock) {
      ensureOpen();
      // re-check: another thread may have created the column family while we waited for the lock
      ColumnFamilyHandle cfHandle = columnFamilies.get(tableName);
      if (cfHandle == null) {
        try (ColumnFamilyOptions cfOptions = new ColumnFamilyOptions()) {
          ColumnFamilyDescriptor cfDescriptor =
              new ColumnFamilyDescriptor(tableName.getBytes(StandardCharsets.UTF_8), cfOptions);
          cfHandle = db.createColumnFamily(cfDescriptor);
        }
        columnFamilies.put(tableName, cfHandle);
      }
      return cfHandle;
    }
  }

  private void ensureOpen() {
    if (closed) {
      throw new IllegalStateException("RocksDB instance is closed");
    }
  }

  // PutItem operation
  @Override
  public void putItem(String tableName, Item item) throws RocksDBException {
    ColumnFamilyHandle cfHandle = getOrCreateColumnFamily(tableName);

    // Convert key to bytes
    byte[] key = SerDeUtils.serializeKey(item.key());
    // Convert attributes to bytes
    byte[] value = SerDeUtils.serializeAttributes(item);

    // Store in RocksDB
    db.put(cfHandle, key, value);

    String storageKey = new String(key, StandardCharsets.UTF_8);
    logger.debug("Item put: {}", storageKey);
  }

  @Override
  public void putItem(String tableName, Item item, Condition condition) throws RocksDBException {
    if (condition == null) {
      putItem(tableName, item);
      return;
    }
    CompiledExpression compiled = ConditionExpressionEvaluator.compile(condition);
    executeTransaction(txCtx -> txCtx.put(tableName, item, condition, compiled));
  }

  //  UpdateItem operation
  @Override
  public void updateItem(String tableName, Item item) throws RocksDBException {
    executeTransaction(txCtx -> txCtx.update(tableName, item));
  }

  @Override
  public void updateItem(String tableName, Item item, Condition condition) throws RocksDBException {
    updateItem(tableName, item, List.of(), condition);
  }

  @Override
  public void updateItem(
      String tableName, Item item, Collection<String> removeAttributes, Condition condition)
      throws RocksDBException {
    ensureOpen();
    Collection<String> removals = removeAttributes == null ? List.of() : removeAttributes;
    TransactionContext.validateRemoveAttributes(item.attributes(), removals);
    if (condition == null) {
      executeTransaction(txCtx -> txCtx.update(tableName, item, removals, null));
      return;
    }
    CompiledExpression compiled = ConditionExpressionEvaluator.compile(condition);
    executeTransaction(txCtx -> txCtx.update(tableName, item, removals, condition, compiled));
  }

  // GetItem operation
  @Override
  public Item getItem(String tableName, Key key) throws RocksDBException {
    Optional<ColumnFamilyHandle> columnFamily = getColumnFamily(tableName);
    if (columnFamily.isEmpty()) {
      logger.debug("Table not found: {}", tableName);
      return null;
    }
    ColumnFamilyHandle cfHandle = columnFamily.get();

    // Convert key to bytes
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    String storageKey = new String(keyBytes, StandardCharsets.UTF_8);

    // Get from RocksDB
    byte[] value = db.get(cfHandle, keyBytes);

    if (value == null) {
      logger.debug("Item not found: {}", storageKey);
      return null;
    }

    // Convert bytes to Map
    Map<String, Object> attributes = SerDeUtils.deserializeAttributes(value);
    Item item = new Item(key, attributes);
    logger.debug("Item found: {}", storageKey);
    return item;
  }

  // Query operation (forward scan returning items only)
  @Override
  public List<Item> query(
      String tableName, String partitionKey, int limit, Optional<SortKeyRange> sortKeyRange)
      throws RocksDBException {
    return query(tableName, partitionKey, limit, sortKeyRange, false).items();
  }

  // Query operation with optional reverse scan and 1-item peek for lastEvaluatedKey cursor
  @Override
  public QueryResult query(
      String tableName,
      String partitionKey,
      int limit,
      Optional<SortKeyRange> sortKeyRange,
      boolean reverse)
      throws RocksDBException {
    ensureOpen();
    if (limit < 0) {
      throw new IllegalArgumentException("Query limit cannot be negative");
    }
    int effectiveLimit = (limit == 0) ? defaultQueryLimit : Math.min(limit, maxQueryLimit);

    List<Item> results = new ArrayList<>();
    Optional<ColumnFamilyHandle> columnFamily = getColumnFamily(tableName);
    if (columnFamily.isEmpty()) {
      logger.debug("Table not found: {}", tableName);
      return new QueryResult(results, Optional.empty());
    }
    ColumnFamilyHandle cfHandle = columnFamily.get();

    Optional<SortKeyRange> range = (sortKeyRange != null) ? sortKeyRange : Optional.empty();
    Optional<RangeBoundary> startSortKey = range.flatMap(SortKeyRange::start);
    Optional<RangeBoundary> endSortKey = range.flatMap(SortKeyRange::end);

    String partitionPrefix = partitionKey + PARTITION_SORT_KEY_SEPARATOR;
    byte[] partitionPrefixBytes = partitionPrefix.getBytes(StandardCharsets.UTF_8);
    byte[] partitionUpperBoundBytes =
        (partitionKey + (char) (PARTITION_SORT_KEY_SEPARATOR + 1)).getBytes(StandardCharsets.UTF_8);
    byte[] startKeyBytes =
        startSortKey
            .map(b -> (partitionPrefix + b.value()).getBytes(StandardCharsets.UTF_8))
            .orElse(null);
    byte[] endKeyBytes =
        endSortKey
            .map(b -> (partitionPrefix + b.value()).getBytes(StandardCharsets.UTF_8))
            .orElse(null);

    // Short-circuit inverted or empty single-point ranges before allocating a native iterator
    if (startKeyBytes != null && endKeyBytes != null) {
      int rangeCmp = Arrays.compareUnsigned(startKeyBytes, endKeyBytes);
      if (rangeCmp > 0
          || (rangeCmp == 0
              && (startSortKey.get().type() == RangeType.EXCLUSIVE
                  || endSortKey.get().type() == RangeType.EXCLUSIVE))) {
        return new QueryResult(results, Optional.empty());
      }
    }

    boolean hasMore = false;
    try (RocksIterator iterator = db.newIterator(cfHandle)) {
      if (!reverse) {
        byte[] seekBytes = (startKeyBytes != null) ? startKeyBytes : partitionPrefixBytes;
        iterator.seek(seekBytes);
        // Advance past the start boundary only when valid and matching the exact exclusive key
        if (iterator.isValid()
            && startKeyBytes != null
            && startSortKey.get().type() == RangeType.EXCLUSIVE
            && Arrays.equals(iterator.key(), startKeyBytes)) {
          iterator.next();
        }
      } else {
        byte[] seekBytes = (endKeyBytes != null) ? endKeyBytes : partitionUpperBoundBytes;
        iterator.seekForPrev(seekBytes);
        // When no end boundary is set, seekForPrev can land on exact upperBoundBytes (e.g.
        // partitionKey + ' ' + ...); the prefix check below immediately terminates.
        if (iterator.isValid()
            && endKeyBytes != null
            && endSortKey.get().type() == RangeType.EXCLUSIVE
            && Arrays.equals(iterator.key(), endKeyBytes)) {
          iterator.prev();
        }
      }

      while (iterator.isValid()) {
        byte[] currentKeyBytes = iterator.key();
        if (currentKeyBytes.length < partitionPrefixBytes.length
            || !Arrays.equals(
                currentKeyBytes,
                0,
                partitionPrefixBytes.length,
                partitionPrefixBytes,
                0,
                partitionPrefixBytes.length)) {
          break;
        }

        // Compare raw unsigned UTF-8 bytes to match RocksDB BytewiseComparator ordering
        if (!reverse && endKeyBytes != null) {
          int cmp = Arrays.compareUnsigned(currentKeyBytes, endKeyBytes);
          if (cmp > 0 || (cmp == 0 && endSortKey.get().type() == RangeType.EXCLUSIVE)) {
            break;
          }
        } else if (reverse && startKeyBytes != null) {
          int cmp = Arrays.compareUnsigned(currentKeyBytes, startKeyBytes);
          if (cmp < 0 || (cmp == 0 && startSortKey.get().type() == RangeType.EXCLUSIVE)) {
            break;
          }
        }

        if (results.size() == effectiveLimit) {
          // Peeked one matching item past effectiveLimit without deserializing its value
          hasMore = true;
          break;
        }

        String currentSortKey =
            new String(
                currentKeyBytes,
                partitionPrefixBytes.length,
                currentKeyBytes.length - partitionPrefixBytes.length,
                StandardCharsets.UTF_8);
        Map<String, Object> attributes = SerDeUtils.deserializeAttributes(iterator.value());
        results.add(new Item(new Key(partitionKey, currentSortKey), attributes));

        if (reverse) {
          iterator.prev();
        } else {
          iterator.next();
        }
      }
      iterator.status();
    }

    Optional<Key> lastEvaluatedKey =
        hasMore ? Optional.of(results.get(results.size() - 1).key()) : Optional.empty();
    logger.debug(
        "QueryResults for: {}{}{} reverse {} limit {} (effective {}) found items: {} hasMore: {}",
        partitionKey,
        PARTITION_SORT_KEY_SEPARATOR,
        range,
        reverse,
        limit,
        effectiveLimit,
        results.size(),
        hasMore);

    return new QueryResult(results, lastEvaluatedKey);
  }

  @Override
  public void deleteItem(String tableName, Key key) throws RocksDBException {
    Optional<ColumnFamilyHandle> columnFamily = getColumnFamily(tableName);
    if (columnFamily.isEmpty()) {
      logger.debug("Table not found, nothing to delete: {}", tableName);
      return;
    }
    ColumnFamilyHandle cfHandle = columnFamily.get();
    byte[] keyBytes = SerDeUtils.serializeKey(key);
    db.delete(cfHandle, keyBytes);
    String storageKey = new String(keyBytes, StandardCharsets.UTF_8);
    logger.debug("Deleted: {}", storageKey);
  }

  @Override
  public void deleteItem(String tableName, Key key, Condition condition) throws RocksDBException {
    if (condition == null) {
      deleteItem(tableName, key);
      return;
    }
    CompiledExpression compiled = ConditionExpressionEvaluator.compile(condition);
    Optional<ColumnFamilyHandle> columnFamily = getColumnFamily(tableName);
    if (columnFamily.isEmpty()) {
      if (!compiled.evaluate(condition.parameters(), null)) {
        throw new ConditionCheckFailedException(tableName, key, condition.expression());
      }
      logger.debug("Table not found, conditional delete is a no-op: {}", tableName);
      return;
    }
    executeTransaction(txCtx -> txCtx.delete(tableName, key, condition, compiled));
  }

  @Override
  public void deleteByPartition(String tableName, String partitionKey) throws RocksDBException {
    ensureOpen();
    List<ValidationResult> pkErrors = KeyValidator.isPartitionKeyValid(partitionKey);
    if (!pkErrors.isEmpty()) {
      throw new IllegalArgumentException(pkErrors.get(0).errorMessage());
    }
    Optional<ColumnFamilyHandle> columnFamily = getColumnFamily(tableName);
    if (columnFamily.isEmpty()) {
      logger.debug("Table not found, nothing to delete for partition: {}", tableName);
      return;
    }
    ColumnFamilyHandle cfHandle = columnFamily.get();
    byte[] beginKey =
        (partitionKey + PARTITION_SORT_KEY_SEPARATOR).getBytes(StandardCharsets.UTF_8);
    byte[] endKey =
        (partitionKey + (char) (PARTITION_SORT_KEY_SEPARATOR + 1)).getBytes(StandardCharsets.UTF_8);

    // RocksDB PessimisticTransactionDB does not support DeleteRangeCF (throws
    // NotSupported/InvalidArgument) because PointLockManager tracks point keys. Scan keys only
    // within [beginKey, endKey) using iterateUpperBound and delete atomically via WriteBatch.
    try (Slice upperBound = new Slice(endKey);
        ReadOptions readOptions = new ReadOptions().setIterateUpperBound(upperBound);
        RocksIterator iterator = db.newIterator(cfHandle, readOptions);
        WriteBatch writeBatch = new WriteBatch()) {
      for (iterator.seek(beginKey); iterator.isValid(); iterator.next()) {
        writeBatch.delete(cfHandle, iterator.key());
      }
      iterator.status();
      if (writeBatch.count() > 0) {
        db.write(transactionWriteOptions, writeBatch);
      }
      logger.debug(
          "Deleted {} item(s) in partition {} of {}", writeBatch.count(), partitionKey, tableName);
    }
  }

  @Override
  public List<BatchGetResult> batchGetItems(List<TableKey> requests) throws RocksDBException {
    ensureOpen();
    if (requests == null || requests.isEmpty()) {
      return List.of();
    }

    int size = requests.size();
    List<Integer> presentIndices = new ArrayList<>(size);
    List<ColumnFamilyHandle> cfHandles = new ArrayList<>(size);
    List<byte[]> keyBytesList = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      TableKey req = Objects.requireNonNull(requests.get(i), "Batch get request cannot be null");
      Objects.requireNonNull(req.tableName(), "Batch get table name cannot be null");
      Objects.requireNonNull(req.key(), "Batch get key cannot be null");
      Optional<ColumnFamilyHandle> cf = getColumnFamily(req.tableName());
      if (cf.isPresent()) {
        presentIndices.add(i);
        cfHandles.add(cf.get());
        keyBytesList.add(SerDeUtils.serializeKey(req.key()));
      }
    }

    byte[][] valuesByIndex = new byte[size][];
    if (!cfHandles.isEmpty()) {
      List<byte[]> rawValues = db.multiGetAsList(cfHandles, keyBytesList);
      for (int i = 0; i < presentIndices.size(); i++) {
        valuesByIndex[presentIndices.get(i)] = rawValues.get(i);
      }
    }

    List<BatchGetResult> results = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      TableKey req = requests.get(i);
      byte[] raw = valuesByIndex[i];
      Item item = raw == null ? null : new Item(req.key(), SerDeUtils.deserializeAttributes(raw));
      results.add(new BatchGetResult(req.tableName(), req.key(), item));
    }
    return results;
  }

  @Override
  public List<Key> batchWriteItems(List<BatchWriteOperation> operations) throws RocksDBException {
    ensureOpen();
    if (operations == null || operations.isEmpty()) {
      return List.of();
    }

    List<Key> modifiedKeys = new ArrayList<>(operations.size());
    try (WriteBatch writeBatch = new WriteBatch()) {
      for (BatchWriteOperation op : operations) {
        Objects.requireNonNull(op, "Batch write operation cannot be null");
        switch (op) {
          case BatchWriteOperation.Put put -> {
            Objects.requireNonNull(put.tableName(), "Batch write put table name cannot be null");
            Objects.requireNonNull(put.item(), "Batch write put item cannot be null");
            Objects.requireNonNull(put.item().key(), "Batch write put key cannot be null");
            ColumnFamilyHandle cfHandle = getOrCreateColumnFamily(put.tableName());
            writeBatch.put(
                cfHandle,
                SerDeUtils.serializeKey(put.item().key()),
                SerDeUtils.serializeAttributes(put.item()));
            modifiedKeys.add(put.item().key());
          }
          case BatchWriteOperation.Delete del -> {
            Objects.requireNonNull(del.tableName(), "Batch write delete table name cannot be null");
            Objects.requireNonNull(del.key(), "Batch write delete key cannot be null");
            Optional<ColumnFamilyHandle> cf = getColumnFamily(del.tableName());
            if (cf.isPresent()) {
              writeBatch.delete(cf.get(), SerDeUtils.serializeKey(del.key()));
            }
            modifiedKeys.add(del.key());
          }
        }
      }
      if (writeBatch.count() > 0) {
        db.write(transactionWriteOptions, writeBatch);
      }
    }
    return modifiedKeys;
  }

  @Override
  public void executeTransaction(TransactionOperations transactionOperations)
      throws RocksDBException {
    ensureOpen();
    try (Transaction transaction =
        db.beginTransaction(transactionWriteOptions, transactionOptions)) {
      try {
        logger.debug("Executing transaction: {}", transaction.getID());
        transactionOperations.doInTransaction(new TransactionContext(this, transaction));
        transaction.commit();
        logger.debug("Transaction committed: {}", transaction.getID());
      } catch (ConditionCheckFailedException e) {
        rollbackQuietly(transaction, e);
        logger.debug(
            "Transaction {} rolled back due to failed condition: {}",
            transaction.getID(),
            e.getMessage());
        throw e;
      } catch (Exception e) {
        rollbackQuietly(transaction, e);
        logger.error("Transaction rolled back: {}", transaction.getID(), e);
        throw e;
      }
    }
  }

  private void rollbackQuietly(Transaction transaction, Exception primary) {
    try {
      transaction.rollback();
    } catch (RocksDBException rollbackEx) {
      primary.addSuppressed(rollbackEx);
    }
  }

  @Override
  public void close() {
    synchronized (columnFamilyLock) {
      if (closed) {
        return;
      }
      logger.info("Closing RocksDB instance");
      closed = true;
      columnFamilies.clear();
      Throwable failure = null;
      // Closing the database also closes every column family handle it owns
      for (AbstractImmutableNativeReference resource :
          List.of(
              db,
              transactionOptions,
              transactionWriteOptions,
              transactionDbOptions,
              dbOptions,
              statistics)) {
        try {
          resource.close();
        } catch (Throwable closeEx) {
          if (failure == null) {
            failure = closeEx;
          } else {
            failure.addSuppressed(closeEx);
          }
        }
      }
      if (failure instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      if (failure instanceof Error error) {
        throw error;
      }
    }
    logger.info("RocksDB instance closed successfully");
  }
}
