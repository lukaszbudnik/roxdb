package com.github.lukaszbudnik.roxdb.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;
import org.rocksdb.Transaction;
import org.rocksdb.TransactionDB;
import org.rocksdb.TransactionDBOptions;
import org.rocksdb.WriteOptions;

class TransactionContextTest {

  private static final String TABLE = "orders";
  private static final Key KEY = new Key("pk", "sk");

  @TempDir Path tempDir;

  private RoxDB roxDB;
  private ColumnFamilyHandle columnFamily;
  private Transaction transaction;
  private TransactionContext context;

  // options captured from the single getForUpdate call of each test
  private ReadOptions capturedReadOptions;
  private boolean readOptionsOwnedDuringCall;

  @BeforeAll
  static void loadRocksDb() {
    RocksDB.loadLibrary();
  }

  @BeforeEach
  void setUp() throws RocksDBException {
    roxDB = mock(RoxDB.class);
    columnFamily = mock(ColumnFamilyHandle.class);
    transaction = mock(Transaction.class);
    when(roxDB.getOrCreateColumnFamily(TABLE)).thenReturn(columnFamily);
    context = new TransactionContext(roxDB, transaction);
  }

  @Test
  void updateReadsExclusivelyAndClosesOptions() throws RocksDBException {
    // Given: the item is absent, so update falls back to a put
    stubGetForUpdate(true, null);
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("status", "new");

    // When
    context.update(TABLE, new Item(KEY, attributes));

    // Then
    assertReadOptionsOwnedDuringCallAndClosedAfter();
    verify(transaction).put(eq(columnFamily), any(byte[].class), any(byte[].class));
  }

  @Test
  void getReadsSharedAndClosesOptions() throws RocksDBException {
    // Given
    stubGetForUpdate(false, null);

    // When
    Item item = context.get(TABLE, KEY);

    // Then
    assertNull(item);
    assertReadOptionsOwnedDuringCallAndClosedAfter();
  }

  @Test
  void readFailureClosesOptions() throws RocksDBException {
    // Given: the native read fails
    when(transaction.getForUpdate(
            any(ReadOptions.class), eq(columnFamily), any(byte[].class), eq(false)))
        .thenAnswer(invocation -> {
          recordReadOptions(invocation.getArgument(0));
          throw new RocksDBException("read failed");
        });

    // When / Then
    RocksDBException thrown = assertThrows(RocksDBException.class, () -> context.get(TABLE, KEY));
    assertEquals("read failed", thrown.getMessage());
    assertReadOptionsOwnedDuringCallAndClosedAfter();
  }

  @Test
  void getExclusiveAndGetForUpdateAcquireExclusiveLockAndCloseOptions() throws RocksDBException {
    stubGetForUpdate(true, null);

    assertNull(context.get(TABLE, KEY, true));
    assertReadOptionsOwnedDuringCallAndClosedAfter();

    assertNull(context.getForUpdate(TABLE, KEY));
    assertReadOptionsOwnedDuringCallAndClosedAfter();

    verify(transaction, times(2))
        .getForUpdate(any(ReadOptions.class), eq(columnFamily), any(byte[].class), eq(true));
  }

  @Test
  void getForUpdateFailureClosesOptions() throws RocksDBException {
    when(transaction.getForUpdate(
            any(ReadOptions.class), eq(columnFamily), any(byte[].class), eq(true)))
        .thenAnswer(invocation -> {
          recordReadOptions(invocation.getArgument(0));
          throw new RocksDBException("exclusive read failed");
        });

    RocksDBException thrown =
        assertThrows(RocksDBException.class, () -> context.getForUpdate(TABLE, KEY));
    assertEquals("exclusive read failed", thrown.getMessage());
    assertReadOptionsOwnedDuringCallAndClosedAfter();
  }

  private void stubGetForUpdate(boolean exclusive, byte[] value) throws RocksDBException {
    when(transaction.getForUpdate(
            any(ReadOptions.class), eq(columnFamily), any(byte[].class), eq(exclusive)))
        .thenAnswer(invocation -> {
          recordReadOptions(invocation.getArgument(0));
          return value;
        });
  }

  private void recordReadOptions(ReadOptions options) {
    capturedReadOptions = options;
    readOptionsOwnedDuringCall = options.isOwningHandle();
  }

  @Test
  void deleteLocksAbsentKeyUntilCommit() throws RocksDBException {
    // Given: a real database with the orders family; the delete of an absent key takes the lock
    Key key = new Key("user123", "profile");
    Map<String, Object> newAttributes = new HashMap<>();
    newAttributes.put("new", "N");
    Map<String, Object> competingAttributes = new HashMap<>();
    competingAttributes.put("from", "T2");

    try (Options options = new Options().setCreateIfMissing(true);
        TransactionDBOptions dbOptions = new TransactionDBOptions();
        TransactionDB db = TransactionDB.open(options, dbOptions, tempDir.toString());
        ColumnFamilyOptions cfOptions = new ColumnFamilyOptions()) {
      ColumnFamilyHandle orders =
          db.createColumnFamily(
              new ColumnFamilyDescriptor(TABLE.getBytes(StandardCharsets.UTF_8), cfOptions));
      when(roxDB.getOrCreateColumnFamily(TABLE)).thenReturn(orders);

      try (WriteOptions writeOptions = new WriteOptions();
          Transaction firstTx = db.beginTransaction(writeOptions);
          Transaction secondTx = db.beginTransaction(writeOptions)) {
        TransactionContext first = new TransactionContext(roxDB, firstTx);
        TransactionContext second = new TransactionContext(roxDB, secondTx);

        // When: the first transaction deletes the absent key and the second tries to put it
        first.delete(TABLE, key);
        secondTx.setLockTimeout(0);
        RocksDBException competing =
            assertThrows(
                RocksDBException.class,
                () -> second.put(TABLE, new Item(key, competingAttributes)));

        // Then: the competing put times out, and only the first update is stored
        assertEquals(Status.Code.TimedOut, competing.getStatus().getCode());
        secondTx.rollback();
        first.update(TABLE, new Item(key, newAttributes));
        firstTx.commit();

        byte[] stored = db.get(orders, SerDeUtils.serializeKey(key));
        assertEquals(newAttributes, SerDeUtils.deserializeAttributes(stored));
      }
    }
  }

  @Test
  void conditionalPutUpdateDeleteAcquireExclusiveLockCloseOptionsAndResolveCfOnce()
      throws RocksDBException {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("status", "OPEN");
    Item item = new Item(KEY, attrs);

    // Conditional put on absent item succeeds with single CF lookup & closed ReadOptions
    stubGetForUpdate(true, null);
    context.put(TABLE, item, Condition.of("item_not_exists()"));
    assertReadOptionsOwnedDuringCallAndClosedAfter();
    verify(roxDB, times(1)).getOrCreateColumnFamily(TABLE);
    verify(transaction).put(eq(columnFamily), any(byte[].class), any(byte[].class));

    // Conditional update fails when condition is unmet without mutating transaction
    stubGetForUpdate(true, SerDeUtils.serializeAttributes(item));
    assertThrows(
        ConditionCheckFailedException.class,
        () -> context.update(TABLE, item, Condition.of("status == 'CLOSED'")));
    assertReadOptionsOwnedDuringCallAndClosedAfter();
    verify(transaction, times(1)).put(eq(columnFamily), any(byte[].class), any(byte[].class));

    // Conditional delete succeeds on matching item
    context.delete(TABLE, KEY, Condition.of("status == 'OPEN'"));
    assertReadOptionsOwnedDuringCallAndClosedAfter();
    verify(transaction).delete(eq(columnFamily), any(byte[].class));

    // Existence-only condition skips Kryo deserialization (succeeds even on non-Kryo raw bytes)
    stubGetForUpdate(true, new byte[] {1, 2, 3});
    context.delete(TABLE, KEY, Condition.of("item_exists()"));
    assertReadOptionsOwnedDuringCallAndClosedAfter();
    verify(transaction, times(2)).delete(eq(columnFamily), any(byte[].class));
  }

  @Test
  void conditionalMethodsDelegateOnNullAndValidateBeforeTouchingStorage() throws RocksDBException {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("status", "OPEN");
    Item item = new Item(KEY, attrs);

    // Invalid condition fails before acquiring CF or touching transaction
    assertThrows(
        IllegalArgumentException.class, () -> context.put(TABLE, item, Condition.of("bad ==")));
    verify(roxDB, never()).getOrCreateColumnFamily(TABLE);

    // Null conditions delegate cleanly to unconditional methods
    stubGetForUpdate(true, null);
    context.put(TABLE, item, null);
    context.update(TABLE, item, null);
    context.delete(TABLE, KEY, null);
    verify(transaction, times(2)).put(eq(columnFamily), any(byte[].class), any(byte[].class));
    verify(transaction, times(1)).delete(eq(columnFamily), any(byte[].class));
  }

  @Test
  void updateWithRemoveAttributesValidatesAndMergesAtomically() throws RocksDBException {
    Map<String, Object> existing = new HashMap<>();
    existing.put("keep", "v1");
    existing.put("drop", "bye");
    stubGetForUpdate(true, SerDeUtils.serializeAttributes(new Item(KEY, existing)));

    Map<String, Object> patch = new HashMap<>();
    patch.put("added", "new");
    context.update(TABLE, new Item(KEY, patch), java.util.List.of("drop", "absent"), null);
    assertReadOptionsOwnedDuringCallAndClosedAfter();

    org.mockito.ArgumentCaptor<byte[]> valueCaptor =
        org.mockito.ArgumentCaptor.forClass(byte[].class);
    verify(transaction).put(eq(columnFamily), any(byte[].class), valueCaptor.capture());
    assertEquals(
        Map.of("keep", "v1", "added", "new"),
        SerDeUtils.deserializeAttributes(valueCaptor.getValue()));

    assertThrows(
        IllegalArgumentException.class,
        () -> context.update(TABLE, new Item(KEY, patch), java.util.List.of(""), null));
    assertThrows(
        IllegalArgumentException.class,
        () -> context.update(TABLE, new Item(KEY, patch), java.util.List.of("added"), null));
  }

  private void assertReadOptionsOwnedDuringCallAndClosedAfter() {
    assertTrue(readOptionsOwnedDuringCall, "ReadOptions must be open during the native read");
    assertFalse(capturedReadOptions.isOwningHandle(), "ReadOptions must be closed after the read");
  }
}
