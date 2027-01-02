package com.github.lukaszbudnik.roxdb.rocksdb;

import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.AbstractImmutableNativeReference;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;

class RoxDBImplTest {

  @TempDir Path dbPath = null;
  RoxDBImpl roxdb = null;

  @BeforeEach
  void setUp() throws RocksDBException {
    roxdb = new RoxDBImpl(dbPath.toString());
  }

  @AfterEach
  void tearDown() {
    roxdb.close();
  }

  @Test
  void crud() throws RocksDBException {
    // Put item
    Key key = new Key("user123", "profile");
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("message", "Hello World");
    attributes.put("number", 123);
    Item item = new Item(key, attributes);
    roxdb.putItem("users", item);

    // Get item
    Item retrievedItem = roxdb.getItem("users", key);
    Assertions.assertEquals(item, retrievedItem);

    // Update item
    Map<String, Object> updatedAttributes = new HashMap<>();
    updatedAttributes.put("new_attribute", "new value");
    updatedAttributes.put("message", "Hello World!");
    Item updatedItem = new Item(key, updatedAttributes);
    roxdb.updateItem("users", updatedItem);

    // Get updated item
    Item retrievedUpdatedItem = roxdb.getItem("users", key);
    Assertions.assertEquals(updatedItem.key(), retrievedUpdatedItem.key());
    // the item is updated and should have attributes from the original retrievedItem and
    // updatedItem merged
    // the size of the attributes map should be 3 and the attributes map should have both entries
    Assertions.assertEquals(3, retrievedUpdatedItem.attributes().size());
    Assertions.assertTrue(
        retrievedUpdatedItem
            .attributes()
            .keySet()
            .containsAll(retrievedItem.attributes().keySet()));
    Assertions.assertTrue(
        retrievedUpdatedItem.attributes().keySet().containsAll(updatedItem.attributes().keySet()));

    // Delete item
    roxdb.deleteItem("users", key);
    Item retrievedDeletedItem = roxdb.getItem("users", key);
    Assertions.assertNull(retrievedDeletedItem);

    // Put item
    Key key2 = new Key("user123", "payment");
    Map<String, Object> attributes2 = new HashMap<>();
    attributes2.put("type", "cash");
    Item item2 = new Item(key2, attributes2);
    // Update on non-existing item will create that item
    roxdb.updateItem("users", item2);

    Item retrievedItem2 = roxdb.getItem("users", key2);
    Assertions.assertEquals(item2, retrievedItem2);
  }

  @Test
  void putGetNestedAttributes() throws RocksDBException {
    // given
    Key key = new Key("user123", "nested");
    Item item = new Item(key, nestedAttributes("hello"));

    // when
    roxdb.putItem("users", item);
    Item retrievedItem = roxdb.getItem("users", key);

    // then
    Assertions.assertEquals(item, retrievedItem);
  }

  @Test
  void concurrentPutUpdateGetNestedAttributes() throws Exception {
    // given
    int threads = 16;
    int iterations = 200;
    // create the table up front: concurrent creation of a new table is ROADMAP item 1.2
    roxdb.putItem("users", new Item(new Key("setup", "setup"), nestedAttributes("setup")));
    CountDownLatch start = new CountDownLatch(1);
    List<String> failures = Collections.synchronizedList(new ArrayList<>());
    List<Future<?>> workers = new ArrayList<>();

    // when
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      for (int t = 0; t < threads; t++) {
        // one partition per thread: concurrent updates of one item are ROADMAP item 1.4
        String partitionKey = "pk" + t;
        workers.add(
            executor.submit(() -> {
              start.await();
              putUpdateGet(partitionKey, iterations, failures);
              return null;
            }));
      }
      start.countDown();
    }
    for (Future<?> worker : workers) {
      worker.get();
    }

    // then
    Assertions.assertTrue(
        failures.isEmpty(),
        () ->
            failures.size()
                + " failed operations, first: "
                + failures.subList(0, Math.min(5, failures.size())));
  }

  private void putUpdateGet(String partitionKey, int iterations, List<String> failures) {
    for (int i = 0; i < iterations; i++) {
      Key key = new Key(partitionKey, "item" + i);
      Map<String, Object> attributes = nestedAttributes(partitionKey + "-" + i);
      Map<String, Object> update = new HashMap<>();
      update.put("extra", nestedAttributes(partitionKey + "-extra-" + i));
      Map<String, Object> expected = new HashMap<>(attributes);
      expected.putAll(update);
      try {
        roxdb.putItem("users", new Item(key, attributes));
        roxdb.updateItem("users", new Item(key, update));
        Item read = roxdb.getItem("users", key);
        if (read == null || !expected.equals(read.attributes())) {
          failures.add(key + " read " + read);
        }
      } catch (Exception e) {
        failures.add(key + " threw " + e);
      }
    }
  }

  @Test
  void query() throws RocksDBException {
    Map<String, Object> profile = new HashMap<>();
    profile.put("message", "Hello World");
    Key profileKey = new Key("user123", "profile");
    Item profileItem = new Item(profileKey, profile);
    roxdb.putItem("users", profileItem);

    Map<String, Object> payment = new HashMap<>();
    payment.put("payment", "12345");
    Key paymentKey = new Key("user123", "payment");
    Item paymentItem = new Item(paymentKey, payment);
    roxdb.putItem("users", paymentItem);

    Map<String, Object> address = new HashMap<>();
    address.put("country", "Poland");
    Key addressKey = new Key("user123", "address");
    Item addressItem = new Item(addressKey, address);
    roxdb.putItem("users", addressItem);

    Map<String, Object> settings = new HashMap<>();
    settings.put("theme", "dark");
    Key settingsKey = new Key("user123", "settings");
    Item settingsItem = new Item(settingsKey, settings);
    roxdb.putItem("users", settingsItem);

    Map<String, Object> profileUser2 = new HashMap<>();
    profileUser2.put("message", "");
    Key profileUser2Key = new Key("user124", "profile");
    Item otherUserItem = new Item(profileUser2Key, profileUser2);
    roxdb.putItem("users", otherUserItem);

    // Query all items
    List<Item> queryResults =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.empty() // empty sort key range
            );
    Assertions.assertEquals(4, queryResults.size());
    // keys are sorted so first is address, payment, then profile
    Assertions.assertEquals(addressItem, queryResults.get(0));
    Assertions.assertEquals(paymentItem, queryResults.get(1));
    Assertions.assertEquals(profileItem, queryResults.get(2));
    Assertions.assertEquals(settingsItem, queryResults.get(3));

    // Query items using sort key start from "p" inclusive
    // for sort key start the inclusive option behaves like startsWith
    // this will include payment, profile, and settings and will exclude address
    List<Item> queryResultsPrefixP =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(SortKeyRange.from(RangeBoundary.inclusive("p"))));
    Assertions.assertEquals(3, queryResultsPrefixP.size());
    Assertions.assertEquals(paymentItem, queryResultsPrefixP.get(0));
    Assertions.assertEquals(profileItem, queryResultsPrefixP.get(1));
    Assertions.assertEquals(settingsItem, queryResultsPrefixP.get(2));

    // Query items using sort key start up to "pro"
    // for sort key end the inclusive option behaves like a full match
    // this will include address and payment, but will exclude "profile"
    List<Item> queryResultsPrefixUpToPro =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(SortKeyRange.to(RangeBoundary.inclusive("pro"))));
    Assertions.assertEquals(2, queryResultsPrefixUpToPro.size());
    Assertions.assertEquals(addressItem, queryResultsPrefixUpToPro.get(0));
    Assertions.assertEquals(paymentItem, queryResultsPrefixUpToPro.get(1));

    // Query items using sort key start between "a" and "s"
    // for sort key start the inclusive option behaves like startsWith
    // for sort key end the inclusive option behaves like a full match
    // this will include address, payment, profile, but will exclude "settings"
    List<Item> queryResultsPrefixAtoS =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(
                SortKeyRange.between(RangeBoundary.inclusive("a"), RangeBoundary.inclusive("s"))));
    Assertions.assertEquals(3, queryResultsPrefixAtoS.size());
    Assertions.assertEquals(addressItem, queryResultsPrefixAtoS.get(0));
    Assertions.assertEquals(paymentItem, queryResultsPrefixAtoS.get(1));
    Assertions.assertEquals(profileItem, queryResultsPrefixAtoS.get(2));
  }

  @Test
  void queryPagination() throws RocksDBException {
    for (int i = 0; i < 100; i++) {
      Map<String, Object> profile = new HashMap<>();
      profile.put("message", "Hello World");
      // pad profile number with leading zeros so that they are sorted correctly by RocksDB (RocksDB
      // sorts keys lexicographically) e.g. profile01, profile02, profile03, etc.
      Key profileKey = new Key("user123", String.format("profile%02d", i));
      Item profileItem = new Item(profileKey, profile);
      roxdb.putItem("users", profileItem);
    }

    // first call
    List<Item> queryResults =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.empty() // empty sort key range
            );
    Assertions.assertEquals(10, queryResults.size());
    for (int i = 0; i < 10; i++) {
      Assertions.assertEquals(String.format("profile%02d", i), queryResults.get(i).key().sortKey());
    }

    // next call
    String lastEvaluatedKey = queryResults.get(9).key().sortKey();
    List<Item> queryResultsNext =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(
                SortKeyRange.from(RangeBoundary.exclusive(lastEvaluatedKey))) // exclusive start key
            );
    Assertions.assertEquals(10, queryResultsNext.size());
    for (int i = 0; i < 10; i++) {
      Assertions.assertEquals("profile" + (i + 10), queryResultsNext.get(i).key().sortKey());
    }
  }

  @Test
  void queryBetweenInclusiveInclusive() throws RocksDBException {
    for (int i = 0; i < 10; i++) {
      Map<String, Object> profile = new HashMap<>();
      profile.put("message", "Hello World");
      // pad profile number with leading zeros so that they are sorted correctly by RocksDB (RocksDB
      // sorts keys lexicographically) e.g. profile01, profile02, profile03, etc.
      Key profileKey = new Key("user123", String.format("profile%02d", i));
      Item profileItem = new Item(profileKey, profile);
      roxdb.putItem("users", profileItem);
    }

    // first call
    List<Item> queryResults =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(
                SortKeyRange.between(
                    RangeBoundary.inclusive("profile02"), RangeBoundary.inclusive("profile07"))));
    Assertions.assertEquals(6, queryResults.size());
    for (int i = 2; i <= 7; i++) {
      Assertions.assertEquals(
          String.format("profile%02d", i), queryResults.get(i - 2).key().sortKey());
    }
  }

  @Test
  void queryBetweenInclusiveExclusive() throws RocksDBException {
    for (int i = 0; i < 10; i++) {
      Map<String, Object> profile = new HashMap<>();
      profile.put("message", "Hello World");
      // pad profile number with leading zeros so that they are sorted correctly by RocksDB (RocksDB
      // sorts keys lexicographically) e.g. profile01, profile02, profile03, etc.
      Key profileKey = new Key("user123", String.format("profile%02d", i));
      Item profileItem = new Item(profileKey, profile);
      roxdb.putItem("users", profileItem);
    }

    // first call
    List<Item> queryResults =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(
                SortKeyRange.between(
                    RangeBoundary.inclusive("profile02"), RangeBoundary.exclusive("profile07"))));
    Assertions.assertEquals(5, queryResults.size());
    for (int i = 2; i < 7; i++) {
      Assertions.assertEquals(
          String.format("profile%02d", i), queryResults.get(i - 2).key().sortKey());
    }
  }

  @Test
  void queryBetweenExclusiveInclusive() throws RocksDBException {
    for (int i = 0; i < 10; i++) {
      Map<String, Object> profile = new HashMap<>();
      profile.put("message", "Hello World");
      // pad profile number with leading zeros so that they are sorted correctly by RocksDB (RocksDB
      // sorts keys lexicographically) e.g. profile01, profile02, profile03, etc.
      Key profileKey = new Key("user123", String.format("profile%02d", i));
      Item profileItem = new Item(profileKey, profile);
      roxdb.putItem("users", profileItem);
    }

    // first call
    List<Item> queryResults =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(
                SortKeyRange.between(
                    RangeBoundary.exclusive("profile02"), RangeBoundary.inclusive("profile07"))));
    Assertions.assertEquals(5, queryResults.size());
    for (int i = 2 + 1; i <= 7; i++) {
      Assertions.assertEquals(
          String.format("profile%02d", i), queryResults.get(i - 3).key().sortKey());
    }
  }

  @Test
  void queryBetweenExclusiveExclusive() throws RocksDBException {
    for (int i = 0; i < 10; i++) {
      Map<String, Object> profile = new HashMap<>();
      profile.put("message", "Hello World");
      // pad profile number with leading zeros so that they are sorted correctly by RocksDB (RocksDB
      // sorts keys lexicographically) e.g. profile01, profile02, profile03, etc.
      Key profileKey = new Key("user123", String.format("profile%02d", i));
      Item profileItem = new Item(profileKey, profile);
      roxdb.putItem("users", profileItem);
    }

    // first call
    List<Item> queryResults =
        roxdb.query(
            "users", // table name
            "user123", // partition key
            10, // limit
            Optional.of(
                SortKeyRange.between(
                    RangeBoundary.exclusive("profile02"), RangeBoundary.exclusive("profile07"))));
    Assertions.assertEquals(4, queryResults.size());
    for (int i = 2 + 1; i < 7; i++) {
      Assertions.assertEquals(
          String.format("profile%02d", i), queryResults.get(i - 3).key().sortKey());
    }
  }

  @Test
  void transaction() throws RocksDBException {
    Key key = new Key("user123", "profile");
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("message", "Hello World");
    attributes.put("number", 123);
    Item item = new Item(key, attributes);

    Key key2 = new Key("user123", "payment");
    Map<String, Object> attributes2 = new HashMap<>();
    attributes2.put("payment", "12345");
    Item item2 = new Item(key2, attributes2);

    String table = "users";

    roxdb.executeTransaction(txCtx -> {
      txCtx.put(table, item);
      // item2 does not exist - update will call put straight away
      txCtx.update(table, item2);
      // item already exists - update will merge new and old attributes
      item.attributes().put("new_attribute", "new value");
      txCtx.update(table, item);
      txCtx.delete(table, key2);
    });

    Item retrievedItem = roxdb.getItem("users", key);
    Assertions.assertEquals(item, retrievedItem);

    Item retrievedItem2 = roxdb.getItem("users", key2);
    Assertions.assertNull(retrievedItem2);
  }

  // test interrupted transaction
  @Test
  void transactionInterrupted() throws RocksDBException {
    Key key = new Key("user123", "profile");
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("message", "Hello World");
    attributes.put("number", 123);
    Item item = new Item(key, attributes);

    Key key2 = new Key("user123", "payment");
    Map<String, Object> attributes2 = new HashMap<>();
    attributes2.put("payment", "12345");
    Item item2 = new Item(key2, attributes2);

    String table = "users";

    Assertions.assertThrows(
        RuntimeException.class,
        () -> {
          roxdb.executeTransaction(txCtx -> {
            txCtx.put(table, item);
            // item2 does not exist - update will call put straight away
            txCtx.update(table, item2);
            // item already exists - update will merge new and old attributes
            item.attributes().put("new_attribute", "new value");
            txCtx.update(table, item);
            txCtx.delete(table, key2);
            throw new RuntimeException("interrupted");
          });
        });
    Item retrievedItem = roxdb.getItem("users", key);
    Assertions.assertNull(retrievedItem);
    Item retrievedItem2 = roxdb.getItem("users", key2);
    Assertions.assertNull(retrievedItem2);
  }

  @Test
  void concurrentCreateOneColumnFamily() throws Exception {
    // given
    int threads = 16;
    String table = "orders";
    // no create before the threads: the first writes to the brand-new table race
    List<Callable<Void>> writers = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      Item item = new Item(new Key("pk" + t, "item"), nestedAttributes("pk" + t));
      writers.add(() -> {
        roxdb.putItem(table, item);
        return null;
      });
    }

    // when
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      runTogether(executor, writers);
    }

    // then
    Assertions.assertEquals(List.of("default", table), columnFamilyNames());
    for (int t = 0; t < threads; t++) {
      Key key = new Key("pk" + t, "item");
      Item read = roxdb.getItem(table, key);
      Assertions.assertNotNull(read, () -> key + " not found");
      Assertions.assertEquals(nestedAttributes("pk" + t), read.attributes());
    }
  }

  @Test
  void nonConformingNamesRemainAfterReopen() throws RocksDBException {
    // given: names the gRPC boundary rejects, stored through the engine
    String shortName = "ab";
    String accented = "caf\u00e9";
    Key key = new Key("user123", "profile");
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("message", "Hello World");
    roxdb.putItem(shortName, new Item(key, attributes));
    roxdb.putItem(accented, new Item(key, attributes));

    // when
    roxdb.close();
    roxdb = new RoxDBImpl(dbPath.toString());

    // then the families are still listed and their items are still readable
    Assertions.assertTrue(columnFamilyNames().containsAll(List.of(shortName, accented)));
    Assertions.assertEquals(attributes, roxdb.getItem(shortName, key).attributes());
    Assertions.assertEquals(attributes, roxdb.getItem(accented, key).attributes());
  }

  @Test
  void concurrentTransactionalUpdatesOnNewTableKeepBothAttributes() throws Exception {
    int rounds = 50;
    Key key = new Key("pk", "item");
    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
      for (int round = 0; round < rounds; round++) {
        // a brand-new table per round, so both transactions meet a missing table
        String table = "race" + round;
        List<Callable<Void>> transactions =
            List.of(
                () -> {
                  updateInTransaction(table, key, "left", "L");
                  return null;
                },
                () -> {
                  updateInTransaction(table, key, "right", "R");
                  return null;
                });
        runTogether(executor, transactions);

        Map<String, Object> read = roxdb.getItem(table, key).attributes();
        Assertions.assertEquals(Map.of("left", "L", "right", "R"), read, () -> "table " + table);
      }
    }
  }

  @Test
  void readsAndDeletesDoNotCreateColumnFamily() throws RocksDBException {
    // given
    Key key = new Key("user123", "profile");
    Map<String, Object> attributes = singleAttribute("message", "Hello World");

    // when
    Item item = roxdb.getItem("missing", key);
    List<Item> items = roxdb.query("missing", "user123", 10, Optional.empty());
    roxdb.deleteItem("missing", key);

    // then
    Assertions.assertNull(item);
    Assertions.assertTrue(items.isEmpty());
    Assertions.assertEquals(List.of("default"), columnFamilyNames());

    // when a write creates the table
    roxdb.updateItem("orders", new Item(key, attributes));

    // then exactly one family is added and the item reads back
    Assertions.assertEquals(List.of("default", "orders"), columnFamilyNames());
    Assertions.assertEquals(attributes, roxdb.getItem("orders", key).attributes());
  }

  @Test
  void transactionalDeleteThenPutOnNewTableKeepsPut() throws RocksDBException {
    Key key = new Key("user123", "profile");

    roxdb.executeTransaction(txCtx -> {
      txCtx.delete("orders", key);
      txCtx.put("orders", new Item(key, singleAttribute("from", "T1")));
    });

    Assertions.assertEquals(
        singleAttribute("from", "T1"), roxdb.getItem("orders", key).attributes());
  }

  @Test
  void concurrentTransactionalWritesCreateOneColumnFamily() throws Exception {
    // given
    int threads = 16;
    String table = "ledger";
    List<Callable<Void>> transactions = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      Item item = new Item(new Key("pk" + t, "item"), singleAttribute("from", "T" + t));
      transactions.add(() -> {
        roxdb.executeTransaction(txCtx -> txCtx.put(table, item));
        return null;
      });
    }

    // when
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      runTogether(executor, transactions);
    }

    // then
    Assertions.assertEquals(List.of("default", table), columnFamilyNames());
    for (int t = 0; t < threads; t++) {
      Key key = new Key("pk" + t, "item");
      Assertions.assertEquals(
          singleAttribute("from", "T" + t), roxdb.getItem(table, key).attributes());
    }
  }

  @Test
  void concurrentTransactionalDeleteAndPutOnNewTableStaySerializable() throws Exception {
    Key a = new Key("pk", "a");
    Key b = new Key("pk", "b");
    int rounds = 50;
    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
      for (int round = 0; round < rounds; round++) {
        // a brand-new table per round, so both transactions race on the table's creation
        String table = "delete" + round;
        List<Callable<Void>> transactions =
            List.of(
                () -> {
                  roxdb.executeTransaction(txCtx -> {
                    txCtx.delete(table, a);
                    txCtx.put(table, new Item(b, singleAttribute("from", "T1")));
                  });
                  return null;
                },
                () -> {
                  roxdb.executeTransaction(txCtx -> {
                    txCtx.put(table, new Item(a, singleAttribute("from", "T2")));
                    txCtx.put(table, new Item(b, singleAttribute("from", "T2")));
                  });
                  return null;
                });
        runTogether(executor, transactions);

        // serial order T1, T2 leaves a=T2 and b=T2; serial order T2, T1 leaves a absent and b=T1
        Item readA = roxdb.getItem(table, a);
        Map<String, Object> readB = roxdb.getItem(table, b).attributes();
        boolean t1ThenT2 =
            readA != null && readA.attributes().equals(singleAttribute("from", "T2"));
        boolean t2ThenT1 = readA == null && readB.equals(singleAttribute("from", "T1"));
        Assertions.assertTrue(
            (t1ThenT2 && readB.equals(singleAttribute("from", "T2"))) || t2ThenT1,
            () -> "table " + table + " a=" + readA + " b=" + readB);
      }
    }
  }

  @Test
  void concurrentFirstWritesToDistinctTablesStayIsolated() throws Exception {
    // given: each key is written to two brand-new tables at the same time
    int keys = 8;
    List<Callable<Void>> writers = new ArrayList<>();
    for (int k = 0; k < keys; k++) {
      Key key = new Key("pk" + k, "item");
      String ledgerLabel = "ledger-" + k;
      String ordersLabel = "orders-" + k;
      writers.add(() -> {
        roxdb.putItem("ledger", new Item(key, singleAttribute("from", ledgerLabel)));
        return null;
      });
      writers.add(() -> {
        roxdb.putItem("orders", new Item(key, singleAttribute("from", ordersLabel)));
        return null;
      });
    }

    // when
    try (ExecutorService executor = Executors.newFixedThreadPool(writers.size())) {
      runTogether(executor, writers);
    }

    // then each table holds only its own labels and both families exist exactly once
    Assertions.assertEquals(List.of("default", "ledger", "orders"), columnFamilyNames());
    for (int k = 0; k < keys; k++) {
      Key key = new Key("pk" + k, "item");
      Assertions.assertEquals(
          singleAttribute("from", "ledger-" + k), roxdb.getItem("ledger", key).attributes());
      Assertions.assertEquals(
          singleAttribute("from", "orders-" + k), roxdb.getItem("orders", key).attributes());
    }
  }

  @Test
  void transactionalGetOnMissingTableCreatesOnlyThatTable() throws RocksDBException {
    Key key = new Key("user123", "profile");

    Item read = getInTransaction("reads", key);

    Assertions.assertNull(read);
    Assertions.assertEquals(List.of("default", "reads"), columnFamilyNames());
  }

  @Test
  void transactionalDeleteOnMissingTableCreatesOnlyThatTable() throws RocksDBException {
    Key key = new Key("user123", "profile");

    roxdb.executeTransaction(txCtx -> txCtx.delete("deletes", key));

    Assertions.assertEquals(List.of("default", "deletes"), columnFamilyNames());
  }

  @Test
  void concurrentDeleteAndUpdateOfOneKeyDoNotResurrectDeletedAttributes() throws Exception {
    // one seeded table; each round races on a new key, so rounds share no state
    String table = "merge";
    int rounds = 50;
    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
      for (int round = 0; round < rounds; round++) {
        Key key = new Key("pk", "item" + round);
        roxdb.putItem(table, new Item(key, singleAttribute("old", "1")));
        List<Callable<Void>> transactions =
            List.of(
                () -> {
                  roxdb.executeTransaction(txCtx -> txCtx.delete(table, key));
                  return null;
                },
                () -> {
                  roxdb.executeTransaction(
                      txCtx -> txCtx.update(table, new Item(key, singleAttribute("extra", "U"))));
                  return null;
                });
        runTogether(executor, transactions);

        // serial order delete, update leaves only extra; serial order update, delete leaves nothing
        Item read = roxdb.getItem(table, key);
        Assertions.assertTrue(
            read == null || read.attributes().equals(singleAttribute("extra", "U")),
            () -> "table " + table + " key " + key + " read " + read);
      }
    }
  }

  @Test
  void readTransactionDoesNotBlockAnotherReadWhileOpen() throws Exception {
    Key key = new Key("user123", "profile");
    Map<String, Object> attributes = singleAttribute("message", "Hello World");
    roxdb.putItem("orders", new Item(key, attributes));
    CountDownLatch firstRead = new CountDownLatch(1);
    CountDownLatch secondRead = new CountDownLatch(1);

    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
      Future<?> first =
          executor.submit(() -> {
            roxdb.executeTransaction(txCtx -> {
              txCtx.get("orders", key);
              firstRead.countDown();
              // keep the first transaction open until the second read has finished
              awaitLatch(secondRead);
            });
            return null;
          });
      awaitLatch(firstRead);

      Item read;
      try {
        read = executor.submit(() -> getInTransaction("orders", key)).get(10, TimeUnit.SECONDS);
      } finally {
        secondRead.countDown();
      }
      first.get(10, TimeUnit.SECONDS);

      Assertions.assertEquals(attributes, read.attributes());
    }
  }

  @Test
  void queryExclusiveStartMissingKeyAndPastEndBoundary() throws RocksDBException {
    for (String sk : List.of("a", "c", "e")) {
      roxdb.putItem("users", new Item(new Key("user#1", sk), singleAttribute("sk", sk)));
    }
    // Sibling partition whose UTF-8 key sorts immediately after user#1\u001F
    roxdb.putItem("users", new Item(new Key("user#10", "a"), singleAttribute("sk", "a")));
    // Higher partition key so some seeks remain valid on another partition while others hit EOF
    roxdb.putItem("users", new Item(new Key("user#2", "m"), singleAttribute("sk", "m")));

    // Exclusive start on missing key "b" returns ["c", "e"], not skipping "c"
    List<Item> afterB =
        roxdb.query(
            "users", "user#1", 10, Optional.of(SortKeyRange.from(RangeBoundary.exclusive("b"))));
    Assertions.assertEquals(
        List.of("c", "e"), afterB.stream().map(i -> i.key().sortKey()).toList());

    // Exclusive start before all keys returns ["a", "c", "e"]
    List<Item> afterZero =
        roxdb.query(
            "users", "user#1", 10, Optional.of(SortKeyRange.from(RangeBoundary.exclusive("0"))));
    Assertions.assertEquals(
        List.of("a", "c", "e"), afterZero.stream().map(i -> i.key().sortKey()).toList());

    // Exclusive start greater than all keys in partition when sibling partition exists
    List<Item> afterZInPartition =
        roxdb.query(
            "users", "user#1", 10, Optional.of(SortKeyRange.from(RangeBoundary.exclusive("z"))));
    Assertions.assertTrue(afterZInPartition.isEmpty());

    // Exclusive start greater than all keys in the entire table (iterator.isValid() == false)
    List<Item> afterEof =
        roxdb.query(
            "users", "user#9", 10, Optional.of(SortKeyRange.from(RangeBoundary.exclusive("z"))));
    Assertions.assertTrue(afterEof.isEmpty());

    // Exclusive start matching exact last key in the entire table
    List<Item> afterLast =
        roxdb.query(
            "users", "user#2", 10, Optional.of(SortKeyRange.from(RangeBoundary.exclusive("m"))));
    Assertions.assertTrue(afterLast.isEmpty());
  }

  @Test
  void querySinglePointAndInvertedRanges() throws RocksDBException {
    for (String sk : List.of("a", "c", "e")) {
      roxdb.putItem("users", new Item(new Key("pk", sk), singleAttribute("sk", sk)));
    }

    Assertions.assertEquals(
        List.of("c"),
        roxdb
            .query(
                "users",
                "pk",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.inclusive("c"), RangeBoundary.inclusive("c"))))
            .stream()
            .map(i -> i.key().sortKey())
            .toList());

    Assertions.assertTrue(
        roxdb
            .query(
                "users",
                "pk",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.exclusive("c"), RangeBoundary.inclusive("c"))))
            .isEmpty());
    Assertions.assertTrue(
        roxdb
            .query(
                "users",
                "pk",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.inclusive("c"), RangeBoundary.exclusive("c"))))
            .isEmpty());
    Assertions.assertTrue(
        roxdb
            .query(
                "users",
                "pk",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.exclusive("c"), RangeBoundary.exclusive("c"))))
            .isEmpty());
    Assertions.assertTrue(
        roxdb
            .query(
                "users",
                "pk",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.inclusive("z"), RangeBoundary.inclusive("a"))))
            .isEmpty());
  }

  @Test
  void queryUtf8RegexMetacharsAndSupplementaryCodePoints() throws RocksDBException {
    List<String> keys = List.of("a.b[0]+*", "caf\u00e9", "\uE000", "\uD83D\uDE80");
    for (String sk : keys) {
      roxdb.putItem("users", new Item(new Key("utf8", sk), singleAttribute("sk", sk)));
    }

    // In unsigned UTF-8 byte order: "a.b[0]+*" < "café" < U+E000 (EF 80 80) < 🚀 (F0 9F 9A 80)
    List<Item> all = roxdb.query("users", "utf8", 10, Optional.empty());
    Assertions.assertEquals(keys, all.stream().map(i -> i.key().sortKey()).toList());

    // End bound at U+E000 inclusive must include U+E000 and exclude 🚀 (opposite of UTF-16 order)
    List<Item> upToBmp =
        roxdb.query(
            "users", "utf8", 10, Optional.of(SortKeyRange.to(RangeBoundary.inclusive("\uE000"))));
    Assertions.assertEquals(
        List.of("a.b[0]+*", "caf\u00e9", "\uE000"),
        upToBmp.stream().map(i -> i.key().sortKey()).toList());

    // Null Optional behaves like empty Optional
    Assertions.assertEquals(4, roxdb.query("users", "utf8", 10, null).size());
  }

  @Test
  void queryLimitSemanticsAndCustomBounds(@TempDir Path customDir) throws RocksDBException {
    for (int i = 0; i < 150; i++) {
      String sk = String.format("item%04d", i);
      roxdb.putItem("paged", new Item(new Key("pk", sk), singleAttribute("idx", i)));
    }

    // limit == 0 uses DEFAULT_QUERY_LIMIT (100)
    List<Item> defaultPage = roxdb.query("paged", "pk", 0, Optional.empty());
    Assertions.assertEquals(RoxDBImpl.DEFAULT_QUERY_LIMIT, defaultPage.size());
    Assertions.assertEquals("item0000", defaultPage.get(0).key().sortKey());
    Assertions.assertEquals("item0099", defaultPage.get(99).key().sortKey());

    // negative limit fails on existing and missing tables without creating a column family
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> roxdb.query("paged", "pk", -1, Optional.empty()));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> roxdb.query("missing", "pk", -5, Optional.empty()));
    Assertions.assertTrue(roxdb.getColumnFamily("missing").isEmpty());

    // Custom default and max limits
    try (RoxDBImpl customDb = new RoxDBImpl(customDir.toString(), 5, 12)) {
      for (int i = 0; i < 20; i++) {
        String sk = String.format("k%02d", i);
        customDb.putItem("paged", new Item(new Key("pk", sk), singleAttribute("idx", i)));
      }
      Assertions.assertEquals(5, customDb.query("paged", "pk", 0, Optional.empty()).size());
      Assertions.assertEquals(12, customDb.query("paged", "pk", 50, Optional.empty()).size());
      Assertions.assertEquals(8, customDb.query("paged", "pk", 8, Optional.empty()).size());
    }

    // Invalid constructor limit bounds fail before opening RocksDB
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> new RoxDBImpl(customDir.toString(), 0, 10));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> new RoxDBImpl(customDir.toString(), 10, 0));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> new RoxDBImpl(customDir.toString(), 15, 10));

    // Closed DB rejects query
    roxdb.close();
    Assertions.assertThrows(
        IllegalStateException.class, () -> roxdb.query("paged", "pk", 1, Optional.empty()));
  }

  @Test
  void concurrentUpdateItemPreservesAllDistinctAttributes() throws Exception {
    int threads = 16;
    Key sameKey = new Key("shared", "profile");

    // 1. Concurrent first updates on a brand-new table and key
    List<Callable<Void>> newTableTasks = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      final int id = t;
      newTableTasks.add(() -> {
        roxdb.updateItem("profiles", new Item(sameKey, singleAttribute("attr_" + id, "val_" + id)));
        return null;
      });
    }
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      runTogether(executor, newTableTasks);
    }

    Map<String, Object> newTableAttrs = roxdb.getItem("profiles", sameKey).attributes();
    Assertions.assertEquals(threads, newTableAttrs.size());
    for (int t = 0; t < threads; t++) {
      Assertions.assertEquals("val_" + t, newTableAttrs.get("attr_" + t));
    }

    // 2. Concurrent updates on an existing item across 25 rounds (8 threads x 25 = 200 updates)
    int roundThreads = 8;
    int rounds = 25;
    Key existingKey = new Key("shared", "existing");
    roxdb.putItem("profiles", new Item(existingKey, singleAttribute("seed", "initial")));
    try (ExecutorService executor = Executors.newFixedThreadPool(roundThreads)) {
      for (int r = 0; r < rounds; r++) {
        final int round = r;
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int t = 0; t < roundThreads; t++) {
          final int id = t;
          tasks.add(() -> {
            roxdb.updateItem(
                "profiles", new Item(existingKey, singleAttribute("r" + round + "_t" + id, id)));
            return null;
          });
        }
        runTogether(executor, tasks);
      }
    }

    Map<String, Object> existingAttrs = roxdb.getItem("profiles", existingKey).attributes();
    Assertions.assertEquals(1 + roundThreads * rounds, existingAttrs.size());
    Assertions.assertEquals("initial", existingAttrs.get("seed"));
    for (int r = 0; r < rounds; r++) {
      for (int t = 0; t < roundThreads; t++) {
        Assertions.assertEquals(t, existingAttrs.get("r" + r + "_t" + t));
      }
    }
  }

  @Test
  void concurrentTransactionsUpdatingSameKeyResolveCleanlyWithoutDeadlock() throws Exception {
    int threads = 16;
    String table = "counters";
    Key mergeKey = new Key("shared", "merge");
    Key counterKey = new Key("shared", "counter");
    roxdb.putItem(table, new Item(counterKey, singleAttribute("count", 0)));

    // 1. Concurrent transactional updates merging distinct attributes on the same key
    List<Callable<Void>> mergeTasks = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      final int id = t;
      mergeTasks.add(() -> {
        roxdb.executeTransaction(
            txCtx -> txCtx.update(table, new Item(mergeKey, singleAttribute("tx_" + id, id))));
        return null;
      });
    }
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      runTogether(executor, mergeTasks);
    }

    Map<String, Object> merged = roxdb.getItem(table, mergeKey).attributes();
    Assertions.assertEquals(threads, merged.size());
    for (int t = 0; t < threads; t++) {
      Assertions.assertEquals(t, merged.get("tx_" + t));
    }

    // 2. Concurrent read-modify-write via getForUpdate() (exclusive lock, zero lock upgrades)
    List<Callable<Void>> incrementTasks = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      incrementTasks.add(() -> {
        roxdb.executeTransaction(txCtx -> {
          Item current = txCtx.getForUpdate(table, counterKey);
          int next = ((Number) current.attributes().get("count")).intValue() + 1;
          txCtx.put(table, new Item(counterKey, singleAttribute("count", next)));
        });
        return null;
      });
    }
    try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      runTogether(executor, incrementTasks);
    }

    Assertions.assertEquals(threads, roxdb.getItem(table, counterKey).attributes().get("count"));
  }

  @Test
  void oppositeLockOrderTransactionsTriggerFastDeadlockDetection() throws Exception {
    String table = "locks";
    Key keyA = new Key("pk", "A");
    Key keyB = new Key("pk", "B");
    roxdb.putItem(table, new Item(keyA, singleAttribute("v", 1)));
    roxdb.putItem(table, new Item(keyB, singleAttribute("v", 1)));

    CyclicBarrier bothHoldFirst = new CyclicBarrier(2);
    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
      Future<Status.Code> tx1 =
          executor.submit(() -> {
            try {
              roxdb.executeTransaction(txCtx -> {
                txCtx.getForUpdate(table, keyA);
                awaitBarrier(bothHoldFirst);
                txCtx.getForUpdate(table, keyB);
              });
              return Status.Code.Ok;
            } catch (RocksDBException e) {
              return e.getStatus().getCode();
            }
          });
      Future<Status.Code> tx2 =
          executor.submit(() -> {
            try {
              roxdb.executeTransaction(txCtx -> {
                txCtx.getForUpdate(table, keyB);
                awaitBarrier(bothHoldFirst);
                txCtx.getForUpdate(table, keyA);
              });
              return Status.Code.Ok;
            } catch (RocksDBException e) {
              return e.getStatus().getCode();
            }
          });

      Status.Code code1 = tx1.get(5, TimeUnit.SECONDS);
      Status.Code code2 = tx2.get(5, TimeUnit.SECONDS);
      List<Status.Code> results = List.of(code1, code2);
      Assertions.assertTrue(
          results.contains(Status.Code.Ok), () -> "Expected one winner, got " + results);
      Assertions.assertTrue(
          results.contains(Status.Code.Busy) || results.contains(Status.Code.TimedOut),
          () -> "Expected one aborted deadlock, got " + results);
    }
  }

  private static void awaitBarrier(CyclicBarrier barrier) {
    try {
      barrier.await(5, TimeUnit.SECONDS);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void queryForwardAndReversePaginationAndBoundaryCombinations() throws RocksDBException {
    // Missing table and empty partition return empty items and no cursor without creating CF
    QueryResult missing = roxdb.query("no_such_table", "user#1", 3, Optional.empty(), true);
    Assertions.assertTrue(missing.items().isEmpty());
    Assertions.assertTrue(missing.lastEvaluatedKey().isEmpty());
    Assertions.assertTrue(roxdb.getColumnFamily("no_such_table").isEmpty());

    for (String sk : List.of("a", "b", "c", "d", "e", "f")) {
      roxdb.putItem("items", new Item(new Key("p", sk), singleAttribute("sk", sk)));
    }
    roxdb.putItem("items", new Item(new Key("p0", "z"), singleAttribute("sk", "z")));
    roxdb.putItem("items", new Item(new Key("p ", "space"), singleAttribute("sk", "space")));

    // Empty partition returns empty items and no cursor
    QueryResult emptyPart = roxdb.query("items", "empty", 3, Optional.empty(), false);
    Assertions.assertTrue(emptyPart.items().isEmpty());
    Assertions.assertTrue(emptyPart.lastEvaluatedKey().isEmpty());

    // Exact page-size boundary (6 items, limit 3): page 1 has cursor, page 2 has NO cursor
    QueryResult fwd1 = roxdb.query("items", "p", 3, Optional.empty(), false);
    Assertions.assertEquals(
        List.of("a", "b", "c"), fwd1.items().stream().map(i -> i.key().sortKey()).toList());
    Assertions.assertEquals(Optional.of(new Key("p", "c")), fwd1.lastEvaluatedKey());

    QueryResult fwd2 =
        roxdb.query(
            "items", "p", 3, Optional.of(SortKeyRange.from(RangeBoundary.exclusive("c"))), false);
    Assertions.assertEquals(
        List.of("d", "e", "f"), fwd2.items().stream().map(i -> i.key().sortKey()).toList());
    Assertions.assertTrue(fwd2.lastEvaluatedKey().isEmpty());

    // Reverse exact page-size boundary
    QueryResult rev1 = roxdb.query("items", "p", 3, Optional.empty(), true);
    Assertions.assertEquals(
        List.of("f", "e", "d"), rev1.items().stream().map(i -> i.key().sortKey()).toList());
    Assertions.assertEquals(Optional.of(new Key("p", "d")), rev1.lastEvaluatedKey());

    QueryResult rev2 =
        roxdb.query(
            "items", "p", 3, Optional.of(SortKeyRange.to(RangeBoundary.exclusive("d"))), true);
    Assertions.assertEquals(
        List.of("c", "b", "a"), rev2.items().stream().map(i -> i.key().sortKey()).toList());
    Assertions.assertTrue(rev2.lastEvaluatedKey().isEmpty());

    // All 4 SortKeyRange combinations in reverse + non-existent exclusive end boundary
    Assertions.assertEquals(
        List.of("e", "d", "c", "b"),
        roxdb
            .query(
                "items",
                "p",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.inclusive("b"), RangeBoundary.inclusive("e"))),
                true)
            .items()
            .stream()
            .map(i -> i.key().sortKey())
            .toList());
    Assertions.assertEquals(
        List.of("d", "c", "b"),
        roxdb
            .query(
                "items",
                "p",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.inclusive("b"), RangeBoundary.exclusive("e"))),
                true)
            .items()
            .stream()
            .map(i -> i.key().sortKey())
            .toList());
    Assertions.assertEquals(
        List.of("e", "d", "c"),
        roxdb
            .query(
                "items",
                "p",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.exclusive("b"), RangeBoundary.inclusive("e"))),
                true)
            .items()
            .stream()
            .map(i -> i.key().sortKey())
            .toList());
    Assertions.assertEquals(
        List.of("d", "c"),
        roxdb
            .query(
                "items",
                "p",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.exclusive("b"), RangeBoundary.exclusive("e"))),
                true)
            .items()
            .stream()
            .map(i -> i.key().sortKey())
            .toList());
    Assertions.assertEquals(
        List.of("b", "a"),
        roxdb
            .query(
                "items", "p", 10, Optional.of(SortKeyRange.to(RangeBoundary.exclusive("b1"))), true)
            .items()
            .stream()
            .map(i -> i.key().sortKey())
            .toList());

    // Inverted range and empty single-point range short-circuit cleanly
    Assertions.assertTrue(
        roxdb
            .query(
                "items",
                "p",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.inclusive("e"), RangeBoundary.inclusive("b"))),
                true)
            .items()
            .isEmpty());
    Assertions.assertTrue(
        roxdb
            .query(
                "items",
                "p",
                10,
                Optional.of(
                    SortKeyRange.between(
                        RangeBoundary.exclusive("c"), RangeBoundary.inclusive("c"))),
                true)
            .items()
            .isEmpty());
  }

  @Test
  void deleteByPartitionRemovesOnlyTargetPartitionAndPersistsAcrossReopen()
      throws RocksDBException {
    // Missing table is a no-op and creates no column family
    roxdb.deleteByPartition("missing_tbl", "user#1");
    Assertions.assertTrue(roxdb.getColumnFamily("missing_tbl").isEmpty());

    // Invalid partition keys rejected before CF lookup
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> roxdb.deleteByPartition("missing_tbl", ""));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            roxdb.deleteByPartition("missing_tbl", "bad" + RoxDBImpl.PARTITION_SORT_KEY_SEPARATOR));
    Assertions.assertTrue(roxdb.getColumnFamily("missing_tbl").isEmpty());

    for (int i = 0; i < 50; i++) {
      roxdb.putItem(
          "users",
          new Item(new Key("user#1", String.format("item%03d", i)), singleAttribute("i", i)));
    }
    roxdb.putItem("users", new Item(new Key("user#0", "a"), singleAttribute("p", "0")));
    roxdb.putItem("users", new Item(new Key("user#1 ", "a"), singleAttribute("p", "space")));
    roxdb.putItem("users", new Item(new Key("user#10", "a"), singleAttribute("p", "10")));
    roxdb.putItem("users", new Item(new Key("user#2", "a"), singleAttribute("p", "2")));

    roxdb.deleteByPartition("users", "user#1");
    // Deleting empty partition again is a safe no-op
    roxdb.deleteByPartition("users", "user#1");

    Assertions.assertTrue(roxdb.query("users", "user#1", 100, Optional.empty()).isEmpty());
    Assertions.assertEquals(1, roxdb.query("users", "user#0", 10, Optional.empty()).size());
    Assertions.assertEquals(1, roxdb.query("users", "user#1 ", 10, Optional.empty()).size());
    Assertions.assertEquals(1, roxdb.query("users", "user#10", 10, Optional.empty()).size());
    Assertions.assertEquals(1, roxdb.query("users", "user#2", 10, Optional.empty()).size());

    // Persistence across close and reopen
    roxdb.close();
    Assertions.assertThrows(
        IllegalStateException.class, () -> roxdb.deleteByPartition("users", "user#2"));
    roxdb = new RoxDBImpl(dbPath.toString());
    Assertions.assertTrue(roxdb.query("users", "user#1", 100, Optional.empty()).isEmpty());
    Assertions.assertEquals(1, roxdb.query("users", "user#10", 10, Optional.empty()).size());
    Assertions.assertEquals(1, roxdb.query("users", "user#2", 10, Optional.empty()).size());
  }

  @Test
  void updateItemWithRemoveAttributesAndConditionsWorksAtomically() throws Exception {
    Key key = new Key("user#1", "doc");
    Map<String, Object> initial = new HashMap<>();
    initial.put("keep", "yes");
    initial.put("update", "old");
    initial.put("drop1", "x");
    initial.put("drop2", "y");
    roxdb.putItem("docs", new Item(key, initial));

    // Atomically add/update and remove attributes in one call (absent removal is a no-op)
    Map<String, Object> patch = new HashMap<>();
    patch.put("update", "new");
    patch.put("added", 42);
    roxdb.updateItem(
        "docs",
        new Item(key, patch),
        List.of("drop1", "never_existed"),
        com.github.lukaszbudnik.roxdb.condition.Condition.of("update == 'old'"));

    Map<String, Object> after1 = roxdb.getItem("docs", key).attributes();
    Assertions.assertEquals(
        Map.of("keep", "yes", "update", "new", "added", 42, "drop2", "y"), after1);

    // Conditional removal succeeds when removed attribute existed; now attribute_not_exists is true
    roxdb.updateItem(
        "docs",
        new Item(key, new HashMap<>()),
        List.of("drop2"),
        com.github.lukaszbudnik.roxdb.condition.Condition.of("attribute_exists(drop2)"));
    Assertions.assertFalse(roxdb.getItem("docs", key).attributes().containsKey("drop2"));
    Assertions.assertThrows(
        com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException.class,
        () ->
            roxdb.updateItem(
                "docs",
                new Item(key, new HashMap<>()),
                List.of("drop1"),
                com.github.lukaszbudnik.roxdb.condition.Condition.of("attribute_exists(drop2)")));

    // Upsert on missing item with removeAttributes
    Key missingKey = new Key("user#2", "doc");
    roxdb.updateItem(
        "docs", new Item(missingKey, singleAttribute("a", 1)), List.of("missing"), null);
    Assertions.assertEquals(Map.of("a", 1), roxdb.getItem("docs", missingKey).attributes());

    // Validation errors fail before creating column families
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            roxdb.updateItem("no_tbl", new Item(key, singleAttribute("a", 1)), List.of(""), null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            roxdb.updateItem("no_tbl", new Item(key, singleAttribute("a", 1)), List.of("a"), null));
    Assertions.assertTrue(roxdb.getColumnFamily("no_tbl").isEmpty());

    // Concurrency: 8 threads add a new attribute while removing their own seeded attribute
    Key sharedKey = new Key("shared", "doc");
    Map<String, Object> seeded = new HashMap<>();
    for (int t = 0; t < 8; t++) {
      seeded.put("old_" + t, t);
    }
    roxdb.putItem("docs", new Item(sharedKey, seeded));
    List<Callable<Void>> tasks = new ArrayList<>();
    for (int t = 0; t < 8; t++) {
      final int id = t;
      tasks.add(() -> {
        roxdb.updateItem(
            "docs",
            new Item(sharedKey, singleAttribute("new_" + id, id)),
            List.of("old_" + id),
            null);
        return null;
      });
    }
    try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
      runTogether(executor, tasks);
    }
    Map<String, Object> finalAttrs = roxdb.getItem("docs", sharedKey).attributes();
    Assertions.assertEquals(8, finalAttrs.size());
    for (int t = 0; t < 8; t++) {
      Assertions.assertFalse(finalAttrs.containsKey("old_" + t));
      Assertions.assertEquals(t, finalAttrs.get("new_" + t));
    }

    // Closed DB rejects 4-arg updateItem
    roxdb.close();
    Assertions.assertThrows(
        IllegalStateException.class,
        () -> roxdb.updateItem("docs", new Item(key, singleAttribute("x", 1)), List.of("y"), null));
    roxdb = new RoxDBImpl(dbPath.toString());
  }

  @Test
  void batchGetAndBatchWriteAcrossMultipleTablesAndPersistence() throws RocksDBException {
    // Empty batches are no-ops
    Assertions.assertTrue(roxdb.batchGetItems(List.of()).isEmpty());
    Assertions.assertTrue(roxdb.batchGetItems(null).isEmpty());
    Assertions.assertTrue(roxdb.batchWriteItems(List.of()).isEmpty());
    Assertions.assertTrue(roxdb.batchWriteItems(null).isEmpty());

    // Null element in tail of batchWriteItems throws before creating any column family
    List<BatchWriteOperation> malformed = new ArrayList<>();
    malformed.add(
        new BatchWriteOperation.Put(
            "should_not_exist", new Item(new Key("u", "1"), singleAttribute("a", 1))));
    malformed.add(null);
    Assertions.assertThrows(NullPointerException.class, () -> roxdb.batchWriteItems(malformed));
    Assertions.assertTrue(roxdb.getColumnFamily("should_not_exist").isEmpty());

    Key k1 = new Key("u1", "profile");
    Key k2 = new Key("u2", "order");
    Key kMissing = new Key("u9", "missing");

    // BatchWriteItems across two tables mixing Put, Delete, and Delete on non-existent table
    List<Key> modified =
        roxdb.batchWriteItems(
            List.of(
                new BatchWriteOperation.Put(
                    "users", new Item(k1, singleAttribute("name", "Alice"))),
                new BatchWriteOperation.Put("orders", new Item(k2, singleAttribute("total", 99))),
                new BatchWriteOperation.Put("users", new Item(kMissing, singleAttribute("tmp", 1))),
                new BatchWriteOperation.Delete("users", kMissing),
                new BatchWriteOperation.Delete("never_created", kMissing)));
    Assertions.assertEquals(List.of(k1, k2, kMissing, kMissing, kMissing), modified);
    Assertions.assertTrue(roxdb.getColumnFamily("never_created").isEmpty());

    // BatchGetItems preserves 1:1 request order and does not create CF for unknown table
    List<BatchGetResult> got =
        roxdb.batchGetItems(
            List.of(
                new TableKey("orders", k2),
                new TableKey("never_created", k1),
                new TableKey("users", k1),
                new TableKey("users", kMissing)));
    Assertions.assertEquals(4, got.size());
    Assertions.assertEquals("orders", got.get(0).tableName());
    Assertions.assertEquals(Map.of("total", 99), got.get(0).item().attributes());
    Assertions.assertEquals("never_created", got.get(1).tableName());
    Assertions.assertNull(got.get(1).item());
    Assertions.assertEquals("users", got.get(2).tableName());
    Assertions.assertEquals(Map.of("name", "Alice"), got.get(2).item().attributes());
    Assertions.assertEquals("users", got.get(3).tableName());
    Assertions.assertNull(got.get(3).item());
    Assertions.assertTrue(roxdb.getColumnFamily("never_created").isEmpty());

    // Reopen verifies durability and closed DB rejects batch ops
    roxdb.close();
    Assertions.assertThrows(IllegalStateException.class, () -> roxdb.batchGetItems(List.of()));
    Assertions.assertThrows(IllegalStateException.class, () -> roxdb.batchWriteItems(List.of()));
    roxdb = new RoxDBImpl(dbPath.toString());
    List<BatchGetResult> afterReopen =
        roxdb.batchGetItems(List.of(new TableKey("users", k1), new TableKey("orders", k2)));
    Assertions.assertEquals(Map.of("name", "Alice"), afterReopen.get(0).item().attributes());
    Assertions.assertEquals(Map.of("total", 99), afterReopen.get(1).item().attributes());
  }

  @Test
  void closeReleasesOpenedAndCreatedHandles() throws RocksDBException {
    ColumnFamilyHandle defaultHandle = roxdb.getColumnFamily("default").orElseThrow();
    ColumnFamilyHandle ordersHandle = roxdb.getOrCreateColumnFamily("orders");
    List<AbstractImmutableNativeReference> nativeResources = roxdb.nativeResourcesForTest();
    for (AbstractImmutableNativeReference resource : nativeResources) {
      Assertions.assertTrue(resource.isOwningHandle(), () -> resource + " should be open");
    }

    roxdb.close();
    roxdb.close();

    Assertions.assertFalse(defaultHandle.isOwningHandle());
    Assertions.assertFalse(ordersHandle.isOwningHandle());
    for (AbstractImmutableNativeReference resource : nativeResources) {
      Assertions.assertFalse(resource.isOwningHandle(), () -> resource + " should be closed");
    }
    Assertions.assertThrows(IllegalStateException.class, () -> roxdb.getColumnFamily("orders"));
    Assertions.assertThrows(
        IllegalStateException.class, () -> roxdb.getOrCreateColumnFamily("orders"));
    Assertions.assertThrows(
        IllegalStateException.class, () -> roxdb.getOrCreateColumnFamily("ledger"));
  }

  @Test
  void secondOpenFailsWithoutDisturbingFirst() throws RocksDBException {
    Assertions.assertThrows(RocksDBException.class, () -> new RoxDBImpl(dbPath.toString()));

    Key key = new Key("user123", "lock");
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("status", "still open");
    Item item = new Item(key, attributes);
    roxdb.putItem("users", item);
    Assertions.assertEquals(item, roxdb.getItem("users", key));
  }

  // Starts all tasks together: each waits on one shared barrier before its action.
  // Callers size the executor to the task count. Waits and joins are bounded to 10 seconds.
  private static void runTogether(ExecutorService executor, List<Callable<Void>> tasks)
      throws Exception {
    CyclicBarrier barrier = new CyclicBarrier(tasks.size());
    List<Future<Void>> futures = new ArrayList<>();
    for (Callable<Void> task : tasks) {
      futures.add(
          executor.submit(() -> {
            barrier.await(10, TimeUnit.SECONDS);
            return task.call();
          }));
    }
    // get() rethrows any failure of a task
    for (Future<Void> future : futures) {
      future.get(10, TimeUnit.SECONDS);
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      if (!latch.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("latch not released in time");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private Item getInTransaction(String table, Key key) throws RocksDBException {
    Item[] read = new Item[1];
    roxdb.executeTransaction(txCtx -> read[0] = txCtx.get(table, key));
    return read[0];
  }

  private void updateInTransaction(String table, Key key, String name, String value)
      throws RocksDBException {
    roxdb.executeTransaction(
        txCtx -> txCtx.update(table, new Item(key, singleAttribute(name, value))));
  }

  private static Map<String, Object> singleAttribute(String name, Object value) {
    Map<String, Object> attributes = new HashMap<>();
    attributes.put(name, value);
    return attributes;
  }

  // Lists the column families on disk, sorted; names are decoded the way they were encoded.
  private List<String> columnFamilyNames() throws RocksDBException {
    try (Options options = new Options()) {
      return RocksDB.listColumnFamilies(options, dbPath.toString()).stream()
          .map(name -> new String(name, Charset.defaultCharset()))
          .sorted()
          .toList();
    }
  }

  // Builds attributes the way ProtoUtils.structToMap does: HashMap for objects, ArrayList for
  // lists, Double for numbers. Other Map/List classes are not registered with Kryo.
  private static Map<String, Object> nestedAttributes(String label) {
    Map<String, Object> inner = new HashMap<>();
    inner.put("label", label);
    inner.put("score", 1.5);

    Map<String, Object> listElement = new HashMap<>();
    listElement.put("id", label);

    List<Object> list = new ArrayList<>();
    list.add(label);
    list.add(7.0);
    list.add(false);
    list.add(null);
    list.add(listElement);
    list.add(new ArrayList<>(List.of(label, 2.0)));

    Map<String, Object> attributes = new HashMap<>();
    attributes.put("str", label);
    attributes.put("num", 42.0);
    attributes.put("bool", true);
    attributes.put("nul", null);
    attributes.put("obj", inner);
    attributes.put("list", list);
    return attributes;
  }
}
