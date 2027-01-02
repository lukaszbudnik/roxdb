package com.github.lukaszbudnik.roxdb.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.lukaszbudnik.roxdb.rocksdb.RoxDBImpl;
import com.github.lukaszbudnik.roxdb.v1.Item;
import com.github.lukaszbudnik.roxdb.v1.ItemRequest;
import com.github.lukaszbudnik.roxdb.v1.ItemResponse;
import com.github.lukaszbudnik.roxdb.v1.Key;
import com.github.lukaszbudnik.roxdb.v1.RoxDBGrpc;
import com.google.protobuf.ListValue;
import com.google.protobuf.NullValue;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/** Round trips through {@link RoxDBGrpcService} backed by a real {@link RoxDBImpl}. */
class RoxDBGrpcServiceRoundTripTest {

  @TempDir Path dbPath;
  private RoxDBImpl roxDB;
  private Server server;
  private ManagedChannel channel;
  private RoxDBGrpc.RoxDBStub asyncStub;

  @BeforeEach
  void setUp() throws IOException, RocksDBException {
    roxDB = new RoxDBImpl(dbPath.toString());
    String serverName = InProcessServerBuilder.generateName();
    server =
        InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .addService(new RoxDBGrpcService(roxDB))
            .build()
            .start();
    channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
    asyncStub = RoxDBGrpc.newStub(channel);
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    roxDB.close();
  }

  @Test
  void putThenGetNestedAttributes() throws Exception {
    // given
    Key key = Key.newBuilder().setPartitionKey("user123").setSortKey("nested").build();
    Struct attributes = nestedAttributes();
    ItemRequest putRequest =
        ItemRequest.newBuilder()
            .setCorrelationId("put")
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable("users")
                    .setItem(Item.newBuilder().setKey(key).setAttributes(attributes)))
            .build();
    ItemRequest getRequest =
        ItemRequest.newBuilder()
            .setCorrelationId("get")
            .setGetItem(ItemRequest.GetItem.newBuilder().setTable("users").setKey(key))
            .build();
    List<ItemResponse> responses = new CopyOnWriteArrayList<>();
    CompletableFuture<Status> streamStatus = new CompletableFuture<>();

    // when
    StreamObserver<ItemRequest> requests =
        asyncStub.processItems(
            new StreamObserver<>() {
              @Override
              public void onNext(ItemResponse response) {
                responses.add(response);
              }

              @Override
              public void onError(Throwable t) {
                streamStatus.complete(Status.fromThrowable(t));
              }

              @Override
              public void onCompleted() {
                streamStatus.complete(Status.OK);
              }
            });
    requests.onNext(putRequest);
    requests.onNext(getRequest);
    requests.onCompleted();
    Status status = streamStatus.get(5, TimeUnit.SECONDS);

    // then
    assertEquals(Status.Code.OK, status.getCode(), () -> "stream failed: " + status);
    assertEquals(2, responses.size());
    ItemResponse getResponse = responses.get(1);
    assertEquals("get", getResponse.getCorrelationId());
    assertTrue(getResponse.getGetItemResponse().hasItem(), () -> "no item in " + getResponse);
    assertEquals(attributes, getResponse.getGetItemResponse().getItem().getAttributes());
  }

  @Test
  void invalidTableDoesNotStopStreamAndReadsDoNotCreateFamilies() throws Exception {
    // given
    Key key = Key.newBuilder().setPartitionKey("user123").setSortKey("profile").build();
    List<ItemRequest> requests =
        List.of(
            ItemRequest.newBuilder()
                .setCorrelationId("invalid-put")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("Default")
                        .setItem(Item.newBuilder().setKey(key)))
                .build(),
            ItemRequest.newBuilder()
                .setCorrelationId("valid-put")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("orders")
                        .setItem(Item.newBuilder().setKey(key).setAttributes(nestedAttributes())))
                .build(),
            ItemRequest.newBuilder()
                .setCorrelationId("missing-get")
                .setGetItem(ItemRequest.GetItem.newBuilder().setTable("unknown_table").setKey(key))
                .build(),
            ItemRequest.newBuilder()
                .setCorrelationId("missing-query")
                .setQuery(
                    ItemRequest.Query.newBuilder()
                        .setTable("unknown_table")
                        .setPartitionKey("user123")
                        .setLimit(10))
                .build(),
            ItemRequest.newBuilder()
                .setCorrelationId("missing-delete")
                .setDeleteItem(
                    ItemRequest.DeleteItem.newBuilder().setTable("unknown_table").setKey(key))
                .build());

    // when
    List<ItemResponse> responses = processItems(requests);

    // then
    assertEquals(5, responses.size());
    ItemResponse invalidPut = responses.get(0);
    assertEquals("invalid-put", invalidPut.getCorrelationId());
    assertEquals(1, invalidPut.getErrors().getErrorCount());
    assertEquals(
        "Table name \"default\" is reserved", invalidPut.getErrors().getError(0).getMessage());
    assertTrue(responses.get(1).hasPutItemResponse(), () -> "no put in " + responses.get(1));
    assertTrue(responses.get(2).hasGetItemResponse(), () -> "no get in " + responses.get(2));
    assertTrue(responses.get(2).getGetItemResponse().hasItemNotFound());
    assertTrue(responses.get(3).hasQueryResponse(), () -> "no query in " + responses.get(3));
    assertTrue(responses.get(3).getQueryResponse().hasItemsQueryResult());
    assertEquals(0, responses.get(3).getQueryResponse().getItemsQueryResult().getItemsCount());
    assertEquals(key, responses.get(4).getDeleteItemResponse().getKey());
    // only the valid table written to is created
    assertEquals(List.of("default", "orders"), columnFamilyNames());
  }

  @Test
  void storedNonConformingNamesAreRejectedOverGrpc() throws Exception {
    // given: families the engine stored before the name rule existed
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("message", "Hello World");
    String[] storedNames = {"ab", "caf\u00e9"};
    for (String name : storedNames) {
      roxDB.putItem(
          name,
          new com.github.lukaszbudnik.roxdb.rocksdb.Item(
              new com.github.lukaszbudnik.roxdb.rocksdb.Key("user123", "profile"), attributes));
    }
    List<ItemRequest> requests =
        List.of(storedNames).stream()
            .map(name ->
                ItemRequest.newBuilder()
                    .setCorrelationId(name)
                    .setGetItem(
                        ItemRequest.GetItem.newBuilder()
                            .setTable(name)
                            .setKey(
                                Key.newBuilder().setPartitionKey("user123").setSortKey("profile")))
                    .build())
            .toList();

    // when
    List<ItemResponse> responses = processItems(requests);

    // then
    for (int i = 0; i < storedNames.length; i++) {
      ItemResponse response = responses.get(i);
      assertEquals(storedNames[i], response.getCorrelationId());
      assertEquals(
          "Table name must be 3-255 characters and contain only letters, digits, '_', '.', and '-'",
          response.getErrors().getError(0).getMessage());
    }
    assertTrue(columnFamilyNames().containsAll(List.of(storedNames)));
  }

  @Test
  void conditionalWritesKeepStreamOpenOnValidationAndPreconditionErrors() throws Exception {
    Key key = Key.newBuilder().setPartitionKey("user123").setSortKey("doc").build();
    Struct v1Attrs =
        Struct.newBuilder()
            .putFields("version", Value.newBuilder().setNumberValue(1.0).build())
            .putFields("status", stringValue("OPEN"))
            .build();
    Struct v2Attrs =
        Struct.newBuilder()
            .putFields("version", Value.newBuilder().setNumberValue(2.0).build())
            .build();
    Struct expectedV1 =
        Struct.newBuilder()
            .putFields("expected", Value.newBuilder().setNumberValue(1.0).build())
            .build();

    List<ItemRequest> requests =
        List.of(
            // 0: invalid syntax returns Errors(code=0) and keeps stream open
            ItemRequest.newBuilder()
                .setCorrelationId("invalid-expr")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("docs")
                        .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                        .setConditionExpression("version =="))
                .build(),
            // 1: valid conditional put (create if not exists)
            ItemRequest.newBuilder()
                .setCorrelationId("put-if-absent")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("docs")
                        .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                        .setConditionExpression("item_not_exists()"))
                .build(),
            // 2: duplicate create fails with FAILED_PRECONDITION (code=9)
            ItemRequest.newBuilder()
                .setCorrelationId("put-duplicate")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("docs")
                        .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                        .setConditionExpression("item_not_exists()"))
                .build(),
            // 3: conditional update with params succeeds
            ItemRequest.newBuilder()
                .setCorrelationId("update-cas")
                .setUpdateItem(
                    ItemRequest.UpdateItem.newBuilder()
                        .setTable("docs")
                        .setItem(Item.newBuilder().setKey(key).setAttributes(v2Attrs))
                        .setConditionExpression("version == params.expected && status == 'OPEN'")
                        .setConditionParams(expectedV1))
                .build(),
            // 4: transaction fails condition and rolls back earlier write
            ItemRequest.newBuilder()
                .setCorrelationId("tx-rollback")
                .setTransactWriteItems(
                    ItemRequest.TransactWriteItems.newBuilder()
                        .addItems(
                            ItemRequest.TransactWriteItem.newBuilder()
                                .setPut(
                                    ItemRequest.PutItem.newBuilder()
                                        .setTable("docs")
                                        .setItem(
                                            Item.newBuilder()
                                                .setKey(
                                                    Key.newBuilder()
                                                        .setPartitionKey("user123")
                                                        .setSortKey("other"))
                                                .setAttributes(v1Attrs))))
                        .addItems(
                            ItemRequest.TransactWriteItem.newBuilder()
                                .setDelete(
                                    ItemRequest.DeleteItem.newBuilder()
                                        .setTable("docs")
                                        .setKey(key)
                                        .setConditionExpression("status == 'CLOSED'"))))
                .build(),
            // 5: get original item shows version 2 preserved
            ItemRequest.newBuilder()
                .setCorrelationId("get-doc")
                .setGetItem(ItemRequest.GetItem.newBuilder().setTable("docs").setKey(key))
                .build(),
            // 6: get rolled-back sibling item shows NOT_FOUND
            ItemRequest.newBuilder()
                .setCorrelationId("get-other")
                .setGetItem(
                    ItemRequest.GetItem.newBuilder()
                        .setTable("docs")
                        .setKey(Key.newBuilder().setPartitionKey("user123").setSortKey("other")))
                .build(),
            // 7: conditional delete succeeds
            ItemRequest.newBuilder()
                .setCorrelationId("delete-ok")
                .setDeleteItem(
                    ItemRequest.DeleteItem.newBuilder()
                        .setTable("docs")
                        .setKey(key)
                        .setConditionExpression("version == 2 && status == 'OPEN'"))
                .build());

    List<ItemResponse> responses = processItems(requests);

    assertEquals(8, responses.size());
    assertEquals("invalid-expr", responses.get(0).getCorrelationId());
    assertTrue(responses.get(0).hasErrors());
    assertEquals(
        Status.Code.INVALID_ARGUMENT.value(), responses.get(0).getErrors().getError(0).getCode());
    assertEquals("put-if-absent", responses.get(1).getCorrelationId());
    assertTrue(responses.get(1).hasPutItemResponse());
    assertEquals("put-duplicate", responses.get(2).getCorrelationId());
    assertTrue(responses.get(2).hasErrors());
    assertEquals(
        Status.Code.FAILED_PRECONDITION.value(),
        responses.get(2).getErrors().getError(0).getCode());
    assertEquals("update-cas", responses.get(3).getCorrelationId());
    assertTrue(responses.get(3).hasUpdateItemResponse());
    assertEquals("tx-rollback", responses.get(4).getCorrelationId());
    assertTrue(responses.get(4).hasErrors());
    assertEquals(
        Status.Code.FAILED_PRECONDITION.value(),
        responses.get(4).getErrors().getError(0).getCode());
    assertEquals("get-doc", responses.get(5).getCorrelationId());
    assertEquals(
        2.0,
        responses
            .get(5)
            .getGetItemResponse()
            .getItem()
            .getAttributes()
            .getFieldsOrThrow("version")
            .getNumberValue());
    assertEquals("get-other", responses.get(6).getCorrelationId());
    assertTrue(responses.get(6).getGetItemResponse().hasItemNotFound());
    assertEquals("delete-ok", responses.get(7).getCorrelationId());
    assertTrue(responses.get(7).hasDeleteItemResponse());

    // Post-delete get confirms removal; missing-table conditional delete creates no CF;
    // malformed numeric literals and NaN/Infinity never kill the bidirectional stream
    Key txKey = Key.newBuilder().setPartitionKey("user123").setSortKey("tx-ok").build();
    Struct nanAttrs =
        Struct.newBuilder()
            .putFields("nan", Value.newBuilder().setNumberValue(Double.NaN).build())
            .putFields("inf", Value.newBuilder().setNumberValue(Double.POSITIVE_INFINITY).build())
            .putFields("status", stringValue("READY"))
            .build();
    Struct nanParam =
        Struct.newBuilder()
            .putFields("x", Value.newBuilder().setNumberValue(Double.NaN).build())
            .build();

    List<ItemResponse> followUp =
        processItems(
            List.of(
                ItemRequest.newBuilder()
                    .setCorrelationId("get-deleted")
                    .setGetItem(ItemRequest.GetItem.newBuilder().setTable("docs").setKey(key))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("bad-hex")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                            .setConditionExpression("0x == 1"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("huge-exp")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                            .setConditionExpression("1e9999999999 == 1"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("put-nan")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(txKey).setAttributes(nanAttrs)))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("update-on-nan-item")
                    .setUpdateItem(
                        ItemRequest.UpdateItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(txKey).setAttributes(v2Attrs))
                            .setConditionExpression("item_exists() && status == 'READY'"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("update-with-nan-param")
                    .setUpdateItem(
                        ItemRequest.UpdateItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(txKey).setAttributes(v2Attrs))
                            .setConditionExpression("version == params.x")
                            .setConditionParams(nanParam))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("tx-cond-ok")
                    .setTransactWriteItems(
                        ItemRequest.TransactWriteItems.newBuilder()
                            .addItems(
                                ItemRequest.TransactWriteItem.newBuilder()
                                    .setUpdate(
                                        ItemRequest.UpdateItem.newBuilder()
                                            .setTable("docs")
                                            .setItem(
                                                Item.newBuilder()
                                                    .setKey(txKey)
                                                    .setAttributes(v1Attrs))
                                            .setConditionExpression("version == 2"))))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("del-missing-table")
                    .setDeleteItem(
                        ItemRequest.DeleteItem.newBuilder()
                            .setTable("never_created")
                            .setKey(key)
                            .setConditionExpression("item_exists()"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("malformed-size-plus")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                            .setConditionExpression("size(+)"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("malformed-mismatched-bracket")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                            .setConditionExpression("a[(1])"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("malformed-attr-bang")
                    .setDeleteItem(
                        ItemRequest.DeleteItem.newBuilder()
                            .setTable("docs")
                            .setKey(key)
                            .setConditionExpression("attribute_exists(!)"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("malformed-unparenthesized-not")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                            .setConditionExpression("status == 'OPEN' AND flag == NOT otherFlag"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("malformed-adjacent-operands")
                    .setPutItem(
                        ItemRequest.PutItem.newBuilder()
                            .setTable("docs")
                            .setItem(Item.newBuilder().setKey(key).setAttributes(v1Attrs))
                            .setConditionExpression("contains(arr 'x')"))
                    .build()));

    assertEquals(13, followUp.size());
    int invalidArg = Status.Code.INVALID_ARGUMENT.value();
    assertTrue(followUp.get(0).getGetItemResponse().hasItemNotFound());
    assertEquals(invalidArg, followUp.get(1).getErrors().getError(0).getCode());
    assertEquals(invalidArg, followUp.get(2).getErrors().getError(0).getCode());
    assertTrue(followUp.get(3).hasPutItemResponse());
    assertTrue(followUp.get(4).hasUpdateItemResponse());
    assertEquals(
        Status.Code.FAILED_PRECONDITION.value(), followUp.get(5).getErrors().getError(0).getCode());
    assertTrue(followUp.get(6).hasTransactWriteItemsResponse());
    assertEquals(
        Status.Code.FAILED_PRECONDITION.value(), followUp.get(7).getErrors().getError(0).getCode());
    assertEquals(invalidArg, followUp.get(8).getErrors().getError(0).getCode());
    assertEquals(invalidArg, followUp.get(9).getErrors().getError(0).getCode());
    assertEquals(invalidArg, followUp.get(10).getErrors().getError(0).getCode());
    assertEquals(invalidArg, followUp.get(11).getErrors().getError(0).getCode());
    assertEquals(invalidArg, followUp.get(12).getErrors().getError(0).getCode());
    assertEquals(List.of("default", "docs"), columnFamilyNames());
  }

  @Test
  void reversePaginationCursorAndDeleteByPartitionRoundTrip() throws Exception {
    for (int i = 1; i <= 5; i++) {
      String sk = String.format("sk%02d", i);
      ItemRequest put =
          ItemRequest.newBuilder()
              .setCorrelationId("put-" + i)
              .setPutItem(
                  ItemRequest.PutItem.newBuilder()
                      .setTable("orders")
                      .setItem(
                          Item.newBuilder()
                              .setKey(Key.newBuilder().setPartitionKey("user#1").setSortKey(sk))
                              .setAttributes(
                                  Struct.newBuilder()
                                      .putFields(
                                          "i", Value.newBuilder().setNumberValue(i).build()))))
              .build();
      processItems(List.of(put));
    }
    // Sibling partitions that must stay intact after deleting user#1
    processItems(
        List.of(
            ItemRequest.newBuilder()
                .setCorrelationId("put-10")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("orders")
                        .setItem(
                            Item.newBuilder()
                                .setKey(
                                    Key.newBuilder()
                                        .setPartitionKey("user#10")
                                        .setSortKey("sk01"))))
                .build(),
            ItemRequest.newBuilder()
                .setCorrelationId("put-2")
                .setPutItem(
                    ItemRequest.PutItem.newBuilder()
                        .setTable("orders")
                        .setItem(
                            Item.newBuilder()
                                .setKey(
                                    Key.newBuilder().setPartitionKey("user#2").setSortKey("sk01"))))
                .build()));

    // Reverse paginate 2 items per page: [sk05, sk04] -> [sk03, sk02] -> [sk01]
    ItemResponse page1 =
        processItems(
                List.of(
                    ItemRequest.newBuilder()
                        .setCorrelationId("p1")
                        .setQuery(
                            ItemRequest.Query.newBuilder()
                                .setTable("orders")
                                .setPartitionKey("user#1")
                                .setLimit(2)
                                .setReverse(true))
                        .build()))
            .get(0);
    assertEquals(
        List.of("sk05", "sk04"),
        page1.getQueryResponse().getItemsQueryResult().getItemsList().stream()
            .map(i -> i.getKey().getSortKey())
            .toList());
    assertTrue(page1.getQueryResponse().hasLastEvaluatedKey());
    assertEquals("sk04", page1.getQueryResponse().getLastEvaluatedKey().getSortKey());

    ItemResponse page2 =
        processItems(
                List.of(
                    ItemRequest.newBuilder()
                        .setCorrelationId("p2")
                        .setQuery(
                            ItemRequest.Query.newBuilder()
                                .setTable("orders")
                                .setPartitionKey("user#1")
                                .setLimit(2)
                                .setReverse(true)
                                .setSortKeyRange(
                                    ItemRequest.SortKeyRange.newBuilder()
                                        .setEnd(
                                            ItemRequest.RangeBoundary.newBuilder()
                                                .setType(ItemRequest.RangeType.EXCLUSIVE)
                                                .setValue("sk04"))))
                        .build()))
            .get(0);
    assertEquals(
        List.of("sk03", "sk02"),
        page2.getQueryResponse().getItemsQueryResult().getItemsList().stream()
            .map(i -> i.getKey().getSortKey())
            .toList());
    assertTrue(page2.getQueryResponse().hasLastEvaluatedKey());

    ItemResponse page3 =
        processItems(
                List.of(
                    ItemRequest.newBuilder()
                        .setCorrelationId("p3")
                        .setQuery(
                            ItemRequest.Query.newBuilder()
                                .setTable("orders")
                                .setPartitionKey("user#1")
                                .setLimit(2)
                                .setReverse(true)
                                .setSortKeyRange(
                                    ItemRequest.SortKeyRange.newBuilder()
                                        .setEnd(
                                            ItemRequest.RangeBoundary.newBuilder()
                                                .setType(ItemRequest.RangeType.EXCLUSIVE)
                                                .setValue("sk02"))))
                        .build()))
            .get(0);
    assertEquals(
        List.of("sk01"),
        page3.getQueryResponse().getItemsQueryResult().getItemsList().stream()
            .map(i -> i.getKey().getSortKey())
            .toList());
    assertTrue(!page3.getQueryResponse().hasLastEvaluatedKey());

    // DeleteByPartition removes only user#1
    List<ItemResponse> delAndVerify =
        processItems(
            List.of(
                ItemRequest.newBuilder()
                    .setCorrelationId("del")
                    .setDeleteByPartition(
                        ItemRequest.DeleteByPartition.newBuilder()
                            .setTable("orders")
                            .setPartitionKey("user#1"))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("q1")
                    .setQuery(
                        ItemRequest.Query.newBuilder()
                            .setTable("orders")
                            .setPartitionKey("user#1")
                            .setLimit(10))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("q10")
                    .setQuery(
                        ItemRequest.Query.newBuilder()
                            .setTable("orders")
                            .setPartitionKey("user#10")
                            .setLimit(10))
                    .build(),
                ItemRequest.newBuilder()
                    .setCorrelationId("q2")
                    .setQuery(
                        ItemRequest.Query.newBuilder()
                            .setTable("orders")
                            .setPartitionKey("user#2")
                            .setLimit(10))
                    .build()));
    assertEquals("user#1", delAndVerify.get(0).getDeleteByPartitionResponse().getPartitionKey());
    assertEquals(0, delAndVerify.get(1).getQueryResponse().getItemsQueryResult().getItemsCount());
    assertEquals(1, delAndVerify.get(2).getQueryResponse().getItemsQueryResult().getItemsCount());
    assertEquals(1, delAndVerify.get(3).getQueryResponse().getItemsQueryResult().getItemsCount());
  }

  @Test
  void attributeRemovalAndBatchOperationsRoundTripAcrossTables() throws Exception {
    Key userKey = Key.newBuilder().setPartitionKey("u1").setSortKey("profile").build();
    Key orderKey = Key.newBuilder().setPartitionKey("u1").setSortKey("order#1").build();
    Key missingKey = Key.newBuilder().setPartitionKey("u9").setSortKey("none").build();

    ItemRequest batchWrite =
        ItemRequest.newBuilder()
            .setCorrelationId("bw-1")
            .setBatchWriteItems(
                ItemRequest.BatchWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.BatchPut.newBuilder()
                                    .setTable("users")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(userKey)
                                            .setAttributes(
                                                Struct.newBuilder()
                                                    .putFields("name", stringValue("Alice"))
                                                    .putFields(
                                                        "legacy", stringValue("remove-me"))))))
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.BatchPut.newBuilder()
                                    .setTable("orders")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(orderKey)
                                            .setAttributes(
                                                Struct.newBuilder()
                                                    .putFields("status", stringValue("PAID")))))))
            .build();

    ItemRequest updateAndRemove =
        ItemRequest.newBuilder()
            .setCorrelationId("upd-rm")
            .setUpdateItem(
                ItemRequest.UpdateItem.newBuilder()
                    .setTable("users")
                    .setItem(
                        Item.newBuilder()
                            .setKey(userKey)
                            .setAttributes(
                                Struct.newBuilder().putFields("tier", stringValue("PRO"))))
                    .addRemoveAttributes("legacy"))
            .build();

    ItemRequest txUpdateRemove =
        ItemRequest.newBuilder()
            .setCorrelationId("tx-upd-rm")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setUpdate(
                                ItemRequest.UpdateItem.newBuilder()
                                    .setTable("orders")
                                    .setConditionExpression("status == 'PAID'")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(orderKey)
                                            .setAttributes(
                                                Struct.newBuilder()
                                                    .putFields(
                                                        "shipped",
                                                        Value.newBuilder()
                                                            .setBoolValue(true)
                                                            .build())))
                                    .addRemoveAttributes("status"))))
            .build();

    ItemRequest batchGet =
        ItemRequest.newBuilder()
            .setCorrelationId("bg-1")
            .setBatchGetItems(
                ItemRequest.BatchGetItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder().setTable("users").setKey(userKey))
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder().setTable("orders").setKey(orderKey))
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder()
                            .setTable("unknown_tbl")
                            .setKey(missingKey)))
            .build();

    ItemRequest invalidBatch =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-bw")
            .setBatchWriteItems(
                ItemRequest.BatchWriteItems.newBuilder()
                    .addItems(ItemRequest.BatchWriteItem.newBuilder()))
            .build();

    List<ItemResponse> responses =
        processItems(List.of(batchWrite, updateAndRemove, txUpdateRemove, batchGet, invalidBatch));
    assertEquals(5, responses.size());
    assertEquals(2, responses.get(0).getBatchWriteItemsResponse().getModifiedKeysCount());
    assertTrue(responses.get(1).hasUpdateItemResponse());
    assertTrue(responses.get(2).hasTransactWriteItemsResponse());

    ItemResponse.BatchGetItemsResponse bgResp = responses.get(3).getBatchGetItemsResponse();
    assertEquals(3, bgResp.getResultsCount());
    assertEquals(
        Map.of("name", "Alice", "tier", "PRO"),
        ProtoUtils.structToMap(bgResp.getResults(0).getItem().getAttributes()));
    assertEquals(
        Map.of("shipped", true),
        ProtoUtils.structToMap(bgResp.getResults(1).getItem().getAttributes()));
    assertTrue(bgResp.getResults(2).hasItemNotFound());
    assertEquals(List.of("default", "orders", "users"), columnFamilyNames());

    assertTrue(responses.get(4).hasErrors());
    assertEquals(
        Status.Code.INVALID_ARGUMENT.value(), responses.get(4).getErrors().getError(0).getCode());
    assertEquals(
        "Invalid batch write operation", responses.get(4).getErrors().getError(0).getMessage());

    // BatchDelete via gRPC removes an existing item across a mixed BatchWriteItems request
    ItemRequest deleteOrderAndPutTemp =
        ItemRequest.newBuilder()
            .setCorrelationId("bw-del")
            .setBatchWriteItems(
                ItemRequest.BatchWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.BatchDelete.newBuilder()
                                    .setTable("orders")
                                    .setKey(orderKey)))
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.BatchPut.newBuilder()
                                    .setTable("users")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(missingKey)
                                            .setAttributes(
                                                Struct.newBuilder()
                                                    .putFields("tmp", stringValue("ok")))))))
            .build();
    ItemRequest verifyAfterDelete =
        ItemRequest.newBuilder()
            .setCorrelationId("bg-after-del")
            .setBatchGetItems(
                ItemRequest.BatchGetItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder().setTable("orders").setKey(orderKey))
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder().setTable("users").setKey(missingKey)))
            .build();

    List<ItemResponse> afterDel = processItems(List.of(deleteOrderAndPutTemp, verifyAfterDelete));
    assertEquals(2, afterDel.size());
    assertEquals(2, afterDel.get(0).getBatchWriteItemsResponse().getModifiedKeysCount());
    assertTrue(afterDel.get(1).getBatchGetItemsResponse().getResults(0).hasItemNotFound());
    assertEquals(
        Map.of("tmp", "ok"),
        ProtoUtils.structToMap(
            afterDel.get(1).getBatchGetItemsResponse().getResults(1).getItem().getAttributes()));
  }

  // sends the requests on one stream and returns the responses in arrival order
  private List<ItemResponse> processItems(List<ItemRequest> requests) throws Exception {
    List<ItemResponse> responses = new CopyOnWriteArrayList<>();
    CompletableFuture<Status> streamStatus = new CompletableFuture<>();
    StreamObserver<ItemRequest> requestObserver =
        asyncStub.processItems(
            new StreamObserver<>() {
              @Override
              public void onNext(ItemResponse response) {
                responses.add(response);
              }

              @Override
              public void onError(Throwable t) {
                streamStatus.complete(Status.fromThrowable(t));
              }

              @Override
              public void onCompleted() {
                streamStatus.complete(Status.OK);
              }
            });
    requests.forEach(requestObserver::onNext);
    requestObserver.onCompleted();
    Status status = streamStatus.get(5, TimeUnit.SECONDS);
    assertEquals(Status.Code.OK, status.getCode(), () -> "stream failed: " + status);
    return responses;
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

  private static Struct nestedAttributes() {
    Struct listElement = Struct.newBuilder().putFields("id", stringValue("hello")).build();
    ListValue innerList =
        ListValue.newBuilder()
            .addValues(stringValue("hello"))
            .addValues(Value.newBuilder().setNumberValue(2.0))
            .build();
    ListValue list =
        ListValue.newBuilder()
            .addValues(stringValue("hello"))
            .addValues(Value.newBuilder().setNumberValue(7.0))
            .addValues(Value.newBuilder().setBoolValue(false))
            .addValues(Value.newBuilder().setNullValue(NullValue.NULL_VALUE))
            .addValues(Value.newBuilder().setStructValue(listElement))
            .addValues(Value.newBuilder().setListValue(innerList))
            .build();
    Struct inner =
        Struct.newBuilder()
            .putFields("label", stringValue("hello"))
            .putFields("score", Value.newBuilder().setNumberValue(1.5).build())
            .build();
    return Struct.newBuilder()
        .putFields("str", stringValue("hello"))
        .putFields("num", Value.newBuilder().setNumberValue(42.0).build())
        .putFields("bool", Value.newBuilder().setBoolValue(true).build())
        .putFields("nul", Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build())
        .putFields("obj", Value.newBuilder().setStructValue(inner).build())
        .putFields("list", Value.newBuilder().setListValue(list).build())
        .build();
  }

  private static Value stringValue(String value) {
    return Value.newBuilder().setStringValue(value).build();
  }
}
