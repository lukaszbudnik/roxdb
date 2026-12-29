package com.github.lukaszbudnik.roxdb.rocksdb;

import static org.junit.jupiter.api.Assertions.*;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;

class RoxDBConditionalWriteTest {
  private static final String TABLE = "items";
  private static final Key KEY = new Key("user#1", "account");

  @TempDir Path tempDir;
  private RoxDBImpl roxDB;

  @BeforeEach
  void setUp() throws RocksDBException {
    roxDB = new RoxDBImpl(tempDir.toString());
  }

  @AfterEach
  void tearDown() {
    if (roxDB != null) {
      roxDB.close();
    }
  }

  @Test
  void conditionalPutUpdateDeleteAndPersistenceAcrossReopen() throws RocksDBException {
    Item initial = new Item(KEY, new HashMap<>(Map.of("status", "OPEN", "version", 1.0)));

    // null condition delegates cleanly to unconditional write
    roxDB.putItem(TABLE, initial, null);
    assertEquals(1.0, roxDB.getItem(TABLE, KEY).attributes().get("version"));

    // create-if-not-exists fails on existing item
    assertThrows(
        ConditionCheckFailedException.class,
        () -> roxDB.putItem(TABLE, initial, Condition.of("item_not_exists()")));

    // conditional update merges attributes atomically when version matches
    roxDB.updateItem(
        TABLE,
        new Item(KEY, new HashMap<>(Map.of("version", 2.0, "owner", "alice"))),
        Condition.of("version == params.expected && status == 'OPEN'", Map.of("expected", 1.0)));
    Item updated = roxDB.getItem(TABLE, KEY);
    assertEquals(2.0, updated.attributes().get("version"));
    assertEquals("OPEN", updated.attributes().get("status"));
    assertEquals("alice", updated.attributes().get("owner"));

    // stale version update fails without altering stored item
    assertThrows(
        ConditionCheckFailedException.class,
        () ->
            roxDB.updateItem(
                TABLE,
                new Item(KEY, new HashMap<>(Map.of("version", 3.0))),
                Condition.of("version == 1")));

    // reopen verifies durability
    roxDB.close();
    roxDB = new RoxDBImpl(tempDir.toString());
    assertEquals(2.0, roxDB.getItem(TABLE, KEY).attributes().get("version"));

    // failed conditional delete keeps item
    assertThrows(
        ConditionCheckFailedException.class,
        () -> roxDB.deleteItem(TABLE, KEY, Condition.of("status == 'CLOSED'")));
    assertNotNull(roxDB.getItem(TABLE, KEY));

    // passing conditional delete removes item
    roxDB.deleteItem(TABLE, KEY, Condition.of("status == 'OPEN' && version == 2"));
    assertNull(roxDB.getItem(TABLE, KEY));
  }

  @Test
  void conditionalDeleteOnMissingTableDoesNotCreateColumnFamily() throws RocksDBException {
    String missingTable = "non_existent";

    assertThrows(
        ConditionCheckFailedException.class,
        () -> roxDB.deleteItem(missingTable, KEY, Condition.of("item_exists()")));
    assertTrue(roxDB.getColumnFamily(missingTable).isEmpty());

    // condition evaluates true against null item and remains a no-op without creating a CF
    assertDoesNotThrow(
        () -> roxDB.deleteItem(missingTable, KEY, Condition.of("item_not_exists()")));
    assertTrue(roxDB.getColumnFamily(missingTable).isEmpty());
  }

  @Test
  void conditionalTransactionRollsBackAllWritesAndSupportsReadYourOwnWrites()
      throws RocksDBException {
    roxDB.putItem(
        "accounts", new Item(new Key("a", "bal"), new HashMap<>(Map.of("amount", 100.0))));
    roxDB.putItem("accounts", new Item(new Key("b", "bal"), new HashMap<>(Map.of("amount", 50.0))));

    // Second item fails condition -> first write must be rolled back completely
    assertThrows(
        ConditionCheckFailedException.class,
        () ->
            roxDB.executeTransaction(tx -> {
              tx.update(
                  "accounts",
                  new Item(new Key("a", "bal"), new HashMap<>(Map.of("amount", 80.0))),
                  Condition.of("amount >= 20"));
              tx.update(
                  "accounts",
                  new Item(new Key("b", "bal"), new HashMap<>(Map.of("amount", 70.0))),
                  Condition.of("amount >= 100"));
            }));

    assertEquals(100.0, roxDB.getItem("accounts", new Key("a", "bal")).attributes().get("amount"));
    assertEquals(50.0, roxDB.getItem("accounts", new Key("b", "bal")).attributes().get("amount"));

    // Read-your-own-writes inside one transaction
    roxDB.executeTransaction(tx -> {
      tx.put(
          "audit",
          new Item(new Key("tx1", "step"), new HashMap<>(Map.of("stage", "CREATED"))),
          Condition.of("item_not_exists()"));
      tx.update(
          "audit",
          new Item(new Key("tx1", "step"), new HashMap<>(Map.of("stage", "COMMITTED"))),
          Condition.of("stage == 'CREATED'"));
    });
    assertEquals(
        "COMMITTED", roxDB.getItem("audit", new Key("tx1", "step")).attributes().get("stage"));
  }

  @Test
  void concurrentConditionalPutAllowsExactlyOneWinner() throws Exception {
    int threads = 16;
    CyclicBarrier barrier = new CyclicBarrier(threads);
    AtomicInteger winners = new AtomicInteger();
    AtomicInteger failedPreconditions = new AtomicInteger();

    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      List<Future<Void>> futures = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        final int workerId = i;
        futures.add(
            executor.submit(
                (Callable<Void>)
                    () -> {
                      barrier.await();
                      try {
                        roxDB.putItem(
                            "locks",
                            new Item(KEY, new HashMap<>(Map.of("winner", (double) workerId))),
                            Condition.of("item_not_exists()"));
                        winners.incrementAndGet();
                      } catch (ConditionCheckFailedException e) {
                        failedPreconditions.incrementAndGet();
                      }
                      return null;
                    }));
      }
      for (Future<Void> future : futures) {
        future.get();
      }
    }

    assertEquals(1, winners.get());
    assertEquals(threads - 1, failedPreconditions.get());
    assertNotNull(roxDB.getItem("locks", KEY));
  }

  @Test
  void concurrentConditionalUpdateCompareAndSwapHasZeroLostUpdates() throws Exception {
    int threads = 16;
    roxDB.putItem("counters", new Item(KEY, new HashMap<>(Map.of("version", 0.0))));
    CyclicBarrier barrier = new CyclicBarrier(threads);
    AtomicInteger winners = new AtomicInteger();
    AtomicInteger conflicts = new AtomicInteger();

    // First single-round contention check: exactly one thread transitions version 0 -> 1
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      List<Future<Void>> futures = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        final int workerId = i;
        futures.add(
            executor.submit(() -> {
              barrier.await();
              try {
                roxDB.updateItem(
                    "counters",
                    new Item(
                        KEY, new HashMap<>(Map.of("version", 1.0, "worker", (double) workerId))),
                    Condition.of("version == 0"));
                winners.incrementAndGet();
              } catch (ConditionCheckFailedException e) {
                conflicts.incrementAndGet();
              }
              return null;
            }));
      }
      for (Future<Void> future : futures) {
        future.get();
      }
    }

    assertEquals(1, winners.get());
    assertEquals(threads - 1, conflicts.get());
    assertEquals(1.0, roxDB.getItem("counters", KEY).attributes().get("version"));
  }

  @Test
  void concurrentConditionalDeleteAllowsExactlyOneWinner() throws Exception {
    int threads = 16;
    roxDB.putItem("ephemeral", new Item(KEY, new HashMap<>(Map.of("state", "READY"))));
    CyclicBarrier barrier = new CyclicBarrier(threads);
    AtomicInteger winners = new AtomicInteger();
    AtomicInteger conflicts = new AtomicInteger();

    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      List<Future<Void>> futures = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        futures.add(
            executor.submit(() -> {
              barrier.await();
              try {
                roxDB.deleteItem("ephemeral", KEY, Condition.of("item_exists()"));
                winners.incrementAndGet();
              } catch (ConditionCheckFailedException e) {
                conflicts.incrementAndGet();
              }
              return null;
            }));
      }
      for (Future<Void> future : futures) {
        future.get();
      }
    }

    assertEquals(1, winners.get());
    assertEquals(threads - 1, conflicts.get());
    assertNull(roxDB.getItem("ephemeral", KEY));
  }
}
