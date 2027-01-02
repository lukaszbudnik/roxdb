package com.github.lukaszbudnik.roxdb.grpc;

import static com.github.lukaszbudnik.roxdb.rocksdb.RoxDBImpl.PARTITION_SORT_KEY_SEPARATOR;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import com.github.lukaszbudnik.roxdb.rocksdb.*;
import com.github.lukaszbudnik.roxdb.v1.*;
import com.github.lukaszbudnik.roxdb.v1.Item;
import com.github.lukaszbudnik.roxdb.v1.Key;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.grpc.*;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.rocksdb.RocksDBException;

@ExtendWith(MockitoExtension.class)
class RoxDBGrpcServiceTest {
  private Server server;
  private ManagedChannel channel;
  private RoxDBGrpc.RoxDBStub asyncStub;
  @Mock private RoxDB roxDB;
  @Captor private ArgumentCaptor<com.github.lukaszbudnik.roxdb.rocksdb.Item> itemCaptor;
  @Captor private ArgumentCaptor<com.github.lukaszbudnik.roxdb.rocksdb.Key> keyCaptor;

  private static final String TABLE_PATTERN_MESSAGE =
      "Table name must be 3-255 characters and contain only letters, digits, '_', '.', and '-'";
  private static final String TABLE_RESERVED_MESSAGE = "Table name \"default\" is reserved";

  @BeforeEach
  void setUp() throws IOException, RocksDBException {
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
  }

  @Test
  void putItem() throws RocksDBException, InterruptedException {
    UUID putItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "pk1";
    String sortKey = "sk1";
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("field1", "value1");
    attributes.put("field2", 123.0);
    attributes.put("field3", true);

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    // putItem is a void method
    doNothing()
        .when(roxDB)
        .putItem(eq(table), any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class));

    ItemRequest putItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(putItemId.toString())
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable(table)
                    .setItem(
                        Item.newBuilder()
                            .setKey(
                                Key.newBuilder()
                                    .setPartitionKey(partitionKey)
                                    .setSortKey(sortKey)
                                    .build())
                            .setAttributes(ProtoUtils.mapToStruct(attributes))
                            .build())
                    .build())
            .build();

    var responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };

    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(putItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB).putItem(eq(table), itemCaptor.capture());
    var capturedItem = itemCaptor.getValue();
    assertEquals(partitionKey, capturedItem.key().partitionKey());
    assertEquals(sortKey, capturedItem.key().sortKey());
    assertEquals(attributes, capturedItem.attributes());

    // verify expected gRPC response
    ItemResponse putItemResponse = responses.get(putItemId.toString());
    assertTrue(
        putItemResponse.hasPutItemResponse(), "Expected to get put item response for " + putItemId);
    assertEquals(putItemId.toString(), putItemResponse.getCorrelationId());
    assertEquals(partitionKey, putItemResponse.getPutItemResponse().getKey().getPartitionKey());
    assertEquals(sortKey, putItemResponse.getPutItemResponse().getKey().getSortKey());
  }

  @Test
  void updateItem() throws RocksDBException, InterruptedException {
    // Test UpdateItem
    UUID updateItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "pk1";
    String sortKey = "sk1";
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("field1", "value1");
    attributes.put("field2", 123.0);
    attributes.put("field3", true);
    ItemRequest updateItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(updateItemId.toString())
            .setUpdateItem(
                ItemRequest.UpdateItem.newBuilder()
                    .setTable(table)
                    .setItem(
                        Item.newBuilder()
                            .setKey(
                                Key.newBuilder()
                                    .setPartitionKey(partitionKey)
                                    .setSortKey(sortKey)
                                    .build())
                            .setAttributes(ProtoUtils.mapToStruct(attributes))
                            .build())
                    .build())
            .build();

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    // updateItem is a void method
    doNothing()
        .when(roxDB)
        .updateItem(eq(table), any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class));

    StreamObserver<ItemResponse> responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };
    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(updateItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB).updateItem(eq(table), itemCaptor.capture());
    var capturedItem = itemCaptor.getValue();
    assertEquals(partitionKey, capturedItem.key().partitionKey());
    assertEquals(sortKey, capturedItem.key().sortKey());
    assertEquals(attributes, capturedItem.attributes());

    // verify expected gRPC response
    ItemResponse updateItemResponse = responses.get(updateItemId.toString());
    assertTrue(
        updateItemResponse.hasUpdateItemResponse(),
        "Expected to get update item response for " + updateItemId);
    assertEquals(updateItemId.toString(), updateItemResponse.getCorrelationId());
    assertEquals(
        partitionKey, updateItemResponse.getUpdateItemResponse().getKey().getPartitionKey());
    assertEquals(sortKey, updateItemResponse.getUpdateItemResponse().getKey().getSortKey());
  }

  @Test
  void deleteItem() throws RocksDBException, InterruptedException {
    // Test DeleteItem
    UUID deleteItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "pk1";
    String sortKey = "sk1";
    ItemRequest deleteItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(deleteItemId.toString())
            .setDeleteItem(
                ItemRequest.DeleteItem.newBuilder()
                    .setTable(table)
                    .setKey(
                        Key.newBuilder().setPartitionKey(partitionKey).setSortKey(sortKey).build())
                    .build())
            .build();

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    // deleteItem is a void method
    doNothing()
        .when(roxDB)
        .deleteItem(eq(table), any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class));

    StreamObserver<ItemResponse> responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };
    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(deleteItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB).deleteItem(eq(table), keyCaptor.capture());
    var capturedKey = keyCaptor.getValue();
    assertEquals(partitionKey, capturedKey.partitionKey());
    assertEquals(sortKey, capturedKey.sortKey());

    // verify expected gRPC response
    ItemResponse deleteItemResponse = responses.get(deleteItemId.toString());
    assertTrue(
        deleteItemResponse.hasDeleteItemResponse(),
        "Expected to get delete item response for " + deleteItemId);
    assertEquals(deleteItemId.toString(), deleteItemResponse.getCorrelationId());
    assertEquals(
        partitionKey, deleteItemResponse.getDeleteItemResponse().getKey().getPartitionKey());
    assertEquals(sortKey, deleteItemResponse.getDeleteItemResponse().getKey().getSortKey());
  }

  @Test
  void getItem() throws RocksDBException, InterruptedException {
    // Test GetItem
    UUID getItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "pk1";
    String sortKey = "sk1";
    ItemRequest getItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(getItemId.toString())
            .setGetItem(
                ItemRequest.GetItem.newBuilder()
                    .setTable(table)
                    .setKey(
                        Key.newBuilder().setPartitionKey(partitionKey).setSortKey(sortKey).build())
                    .build())
            .build();

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    // getItem is a void method
    // create sample item
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("field1", "value1");
    attributes.put("field2", 123.0);
    attributes.put("field3", true);
    var item =
        new com.github.lukaszbudnik.roxdb.rocksdb.Item(
            new com.github.lukaszbudnik.roxdb.rocksdb.Key(partitionKey, sortKey), attributes);
    when(roxDB.getItem(eq(table), any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class)))
        .thenReturn(item);

    StreamObserver<ItemResponse> responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(getItemId.toString(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };
    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(getItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB).getItem(eq(table), keyCaptor.capture());
    var capturedKey = keyCaptor.getValue();
    assertEquals(partitionKey, capturedKey.partitionKey());
    assertEquals(sortKey, capturedKey.sortKey());

    // verify expected gRPC response
    ItemResponse getItemResponse = responses.get(getItemId.toString());
    assertTrue(
        getItemResponse.hasGetItemResponse(), "Expected to get get item response for " + getItemId);
    assertEquals(getItemId.toString(), getItemResponse.getCorrelationId());
    assertEquals(
        partitionKey, getItemResponse.getGetItemResponse().getItem().getKey().getPartitionKey());
    assertEquals(sortKey, getItemResponse.getGetItemResponse().getItem().getKey().getSortKey());
    assertEquals(
        attributes,
        ProtoUtils.structToMap(getItemResponse.getGetItemResponse().getItem().getAttributes()));
  }

  @Test
  void getItemNotFound() throws RocksDBException, InterruptedException {
    // Test GetItem
    UUID getItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "pk1";
    String sortKey = "sk1";
    ItemRequest getItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(getItemId.toString())
            .setGetItem(
                ItemRequest.GetItem.newBuilder()
                    .setTable(table)
                    .setKey(
                        Key.newBuilder().setPartitionKey(partitionKey).setSortKey(sortKey).build())
                    .build())
            .build();

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    // getItem returns null
    when(roxDB.getItem(eq(table), any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class)))
        .thenReturn(null);

    StreamObserver<ItemResponse> responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(getItemId.toString(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };
    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(getItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB).getItem(eq(table), keyCaptor.capture());
    var capturedKey = keyCaptor.getValue();
    assertEquals(partitionKey, capturedKey.partitionKey());
    assertEquals(sortKey, capturedKey.sortKey());

    // verify expected gRPC response
    ItemResponse getItemResponse = responses.get(getItemId.toString());
    assertTrue(
        getItemResponse.hasGetItemResponse(), "Expected to get get item response for " + getItemId);
    assertEquals(getItemId.toString(), getItemResponse.getCorrelationId());
    assertEquals(
        partitionKey,
        getItemResponse.getGetItemResponse().getItemNotFound().getKey().getPartitionKey());
    assertEquals(
        sortKey, getItemResponse.getGetItemResponse().getItemNotFound().getKey().getSortKey());
  }

  @Test
  void query() throws RocksDBException, InterruptedException {
    // Setup test data
    String table = "table";
    String partitionKey = "test-partition";
    String sortKeyPrefix = "sort-key-";
    int numberOfQueryItems = 3;

    Map<String, ItemResponse> responses = new HashMap<>();
    CountDownLatch latch = new CountDownLatch(1);

    // setup RoxDB.query mock to return 3 items
    Optional<SortKeyRange> sortKeyRange =
        Optional.of(
            SortKeyRange.between(
                RangeBoundary.inclusive(sortKeyPrefix + "0"),
                RangeBoundary.inclusive(sortKeyPrefix + "2")));

    when(roxDB.query(eq(table), eq(partitionKey), eq(10), eq(sortKeyRange), eq(false)))
        .thenReturn(
            new QueryResult(
                List.of(
                    new com.github.lukaszbudnik.roxdb.rocksdb.Item(
                        new com.github.lukaszbudnik.roxdb.rocksdb.Key(
                            partitionKey, sortKeyPrefix + "0"),
                        Map.of("field", "value1")),
                    new com.github.lukaszbudnik.roxdb.rocksdb.Item(
                        new com.github.lukaszbudnik.roxdb.rocksdb.Key(
                            partitionKey, sortKeyPrefix + "1"),
                        Map.of("field", "value2")),
                    new com.github.lukaszbudnik.roxdb.rocksdb.Item(
                        new com.github.lukaszbudnik.roxdb.rocksdb.Key(
                            partitionKey, sortKeyPrefix + "2"),
                        Map.of("field", "value3"))),
                Optional.empty()));

    // Create and store test items
    StreamObserver<ItemRequest> requestObserver =
        asyncStub.processItems(
            new StreamObserver<ItemResponse>() {
              @Override
              public void onNext(ItemResponse response) {
                responses.put(response.getCorrelationId(), response);
                latch.countDown();
              }

              @Override
              public void onError(Throwable t) {
                fail("Unexpected error: " + t.getMessage());
              }

              @Override
              public void onCompleted() {
                // Do nothing
              }
            });

    // Perform query
    UUID queryId = UUID.randomUUID();
    // sort keys are inclusive so this will be 3 items: 0, 1, 2
    String sortKeyStart = sortKeyPrefix + "0";
    String sortKeyEnd = sortKeyPrefix + "2";
    ItemRequest.Query queryRequest =
        ItemRequest.Query.newBuilder()
            .setTable(table)
            .setPartitionKey(partitionKey)
            .setLimit(10)
            .setSortKeyRange(
                ItemRequest.SortKeyRange.newBuilder()
                    .setStart(
                        ItemRequest.RangeBoundary.newBuilder()
                            .setType(ItemRequest.RangeType.INCLUSIVE)
                            .setValue(sortKeyStart)
                            .build())
                    .setEnd(
                        ItemRequest.RangeBoundary.newBuilder()
                            .setType(ItemRequest.RangeType.INCLUSIVE)
                            .setValue(sortKeyEnd)
                            .build())
                    .build())
            .build();

    ItemRequest request =
        ItemRequest.newBuilder()
            .setCorrelationId(queryId.toString())
            .setQuery(queryRequest)
            .build();

    requestObserver.onNext(request);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    verify(roxDB).query(eq(table), eq(partitionKey), eq(10), eq(sortKeyRange), eq(false));

    // Verify query response
    ItemResponse queryResponse = responses.get(queryId.toString());
    assertNotNull(queryResponse, "Expected query response");
    assertTrue(queryResponse.hasQueryResponse(), "Expected query result");

    ItemResponse.QueryResponse queryResult = queryResponse.getQueryResponse();
    assertEquals(
        numberOfQueryItems,
        queryResult.getItemsQueryResult().getItemsCount(),
        "Expected to receive " + numberOfQueryItems + " inserted items");

    // Verify query results contain all inserted items
    Set<String> returnedSortKeys =
        queryResult.getItemsQueryResult().getItemsList().stream()
            .map(item -> item.getKey().getSortKey())
            .collect(Collectors.toSet());

    for (int i = 0; i < numberOfQueryItems; i++) {
      String expectedSortKey = sortKeyPrefix + i;
      assertTrue(
          returnedSortKeys.contains(expectedSortKey),
          "Expected to find item with sort key: " + expectedSortKey);
    }
  }

  @Test
  void handleRockDBExceptions() throws RocksDBException, InterruptedException {
    UUID putItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "pk1";
    String sortKey = "sk1";
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("field1", "value1");
    attributes.put("field2", 123.0);
    attributes.put("field3", true);

    CountDownLatch latch = new CountDownLatch(1);
    Map<Status.Code, StatusRuntimeException> responses = new HashMap<>();

    // mock throw exception
    doThrow(new RocksDBException("Test exception"))
        .when(roxDB)
        .putItem(eq(table), any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class));

    ItemRequest putItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(putItemId.toString())
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable(table)
                    .setItem(
                        Item.newBuilder()
                            .setKey(
                                Key.newBuilder()
                                    .setPartitionKey(partitionKey)
                                    .setSortKey(sortKey)
                                    .build())
                            .setAttributes(ProtoUtils.mapToStruct(attributes))
                            .build())
                    .build())
            .build();

    var responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            fail("onNext should not be called");
          }

          @Override
          public void onError(Throwable throwable) {
            StatusRuntimeException exception = (StatusRuntimeException) throwable;
            responses.put(exception.getStatus().getCode(), exception);
            latch.countDown();
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };

    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(putItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB).putItem(eq(table), itemCaptor.capture());
    var capturedItem = itemCaptor.getValue();
    assertEquals(partitionKey, capturedItem.key().partitionKey());
    assertEquals(sortKey, capturedItem.key().sortKey());
    assertEquals(attributes, capturedItem.attributes());

    // verify expected gRPC response
    StatusRuntimeException putItemException = responses.get(Status.INTERNAL.getCode());
    assertNotNull(putItemException, "Expected to get put item exception");
    assertEquals("Internal server error", putItemException.getStatus().getDescription());
    // verify Metadata correlationId
    assertEquals(
        putItemId.toString(),
        putItemException
            .getTrailers()
            .get(Metadata.Key.of("correlationId", Metadata.ASCII_STRING_MARSHALLER)));
    // verify Metadata exception
    assertEquals(
        RocksDBException.class.getCanonicalName(),
        putItemException
            .getTrailers()
            .get(Metadata.Key.of("exception", Metadata.ASCII_STRING_MARSHALLER)));
  }

  @Test
  void transactWriteItems() throws InterruptedException, RocksDBException {
    // Create test data
    UUID transactWriteItemsId = UUID.randomUUID();

    // Create a Key
    Key key1 = Key.newBuilder().setPartitionKey("customer#122").setSortKey("order#456").build();

    // Create attributes for the item
    Struct.Builder attributes1 = Struct.newBuilder();
    attributes1.putFields("name", Value.newBuilder().setStringValue("Test Item").build());
    attributes1.putFields("price", Value.newBuilder().setNumberValue(99.99).build());

    // Create an Item
    Item item1 = Item.newBuilder().setKey(key1).setAttributes(attributes1.build()).build();

    // Create PutItem operation
    String table1 = "table1";
    ItemRequest.PutItem putItem =
        ItemRequest.PutItem.newBuilder().setTable(table1).setItem(item1).build();

    Key key2 = Key.newBuilder().setPartitionKey("customer#123").setSortKey("order#456").build();

    // Create attributes for the item
    Struct.Builder attributes2 = Struct.newBuilder();
    attributes2.putFields("name", Value.newBuilder().setStringValue("Test Item").build());
    attributes2.putFields("price", Value.newBuilder().setNumberValue(99.99).build());

    // Create an Item
    Item item2 = Item.newBuilder().setKey(key2).setAttributes(attributes2.build()).build();
    // Update an Item
    String table2 = "table2";
    ItemRequest.UpdateItem updateItem =
        ItemRequest.UpdateItem.newBuilder().setTable(table2).setItem(item2).build();

    // Create DeleteItem operation
    Key key3 = Key.newBuilder().setPartitionKey("customer#124").setSortKey("order#457").build();
    String table3 = "table3";
    ItemRequest.DeleteItem deleteItem =
        ItemRequest.DeleteItem.newBuilder().setTable(table3).setKey(key3).build();

    // Create TransactWriteItems with multiple operations
    ItemRequest.TransactWriteItems transactWriteItems =
        ItemRequest.TransactWriteItems.newBuilder()
            .addItems(ItemRequest.TransactWriteItem.newBuilder().setPut(putItem).build())
            .addItems(ItemRequest.TransactWriteItem.newBuilder().setUpdate(updateItem).build())
            .addItems(ItemRequest.TransactWriteItem.newBuilder().setDelete(deleteItem).build())
            .build();

    // Create the main ItemRequest
    ItemRequest request =
        ItemRequest.newBuilder()
            .setCorrelationId(transactWriteItemsId.toString())
            .setTransactWriteItems(transactWriteItems)
            .build();

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    TransactionContext mockedTxContext = mock(TransactionContext.class);

    doAnswer(
            invocation -> {
              // Get the TransactionOperations (the lambda) passed as the argument
              TransactionOperations transactionOperationsCallback = invocation.getArgument(0);

              // Execute the lambda, passing the mocked TransactionContext
              transactionOperationsCallback.doInTransaction(mockedTxContext);

              // Simulate successful execution by returning null (since the interface is Void)
              return null;
            })
        .when(roxDB)
        .executeTransaction(any(TransactionOperations.class));

    StreamObserver<ItemResponse> responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };
    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(request);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify Mocks were called
    verify(roxDB, times(1)).executeTransaction(any(TransactionOperations.class));

    // Verify that the correct operations were called on the mocked TransactionContext
    verify(mockedTxContext, times(1))
        .put(eq(table1), any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class));
    verify(mockedTxContext, times(1))
        .update(eq(table2), any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class));
    verify(mockedTxContext, times(1))
        .delete(eq(table3), any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class));

    // verify expected gRPC response
    ItemResponse transactWriteItemsResponse = responses.get(transactWriteItemsId.toString());
    assertTrue(
        transactWriteItemsResponse.hasTransactWriteItemsResponse(),
        "Expected to get transact write items response for " + transactWriteItemsId);
    assertEquals(transactWriteItemsId.toString(), transactWriteItemsResponse.getCorrelationId());
    assertEquals(
        3,
        transactWriteItemsResponse
            .getTransactWriteItemsResponse()
            .getTransactWriteItemsResult()
            .getModifiedKeysCount(),
        "Expected to receive 2 items in transact write items response");
    // first key in response should be the one from put item
    assertEquals(
        key1.getPartitionKey() + "#" + key1.getSortKey(),
        transactWriteItemsResponse
                .getTransactWriteItemsResponse()
                .getTransactWriteItemsResult()
                .getModifiedKeys(0)
                .getPartitionKey()
            + "#"
            + transactWriteItemsResponse
                .getTransactWriteItemsResponse()
                .getTransactWriteItemsResult()
                .getModifiedKeys(0)
                .getSortKey());
    // second key in response should be the one from update item
    assertEquals(
        key2.getPartitionKey() + "#" + key2.getSortKey(),
        transactWriteItemsResponse
                .getTransactWriteItemsResponse()
                .getTransactWriteItemsResult()
                .getModifiedKeys(1)
                .getPartitionKey()
            + "#"
            + transactWriteItemsResponse
                .getTransactWriteItemsResponse()
                .getTransactWriteItemsResult()
                .getModifiedKeys(1)
                .getSortKey());
    // third key in response should be the one from delete item
    assertEquals(
        key3.getPartitionKey() + "#" + key3.getSortKey(),
        transactWriteItemsResponse
                .getTransactWriteItemsResponse()
                .getTransactWriteItemsResult()
                .getModifiedKeys(2)
                .getPartitionKey()
            + "#"
            + transactWriteItemsResponse
                .getTransactWriteItemsResponse()
                .getTransactWriteItemsResult()
                .getModifiedKeys(2)
                .getSortKey());
  }

  @Test
  void putItemValidationErrors() throws RocksDBException, InterruptedException {
    UUID putItemId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "";
    String sortKey = "";
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("field1", "value1");
    attributes.put("field2", 123.0);
    attributes.put("field3", true);

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    ItemRequest putItemRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(putItemId.toString())
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable(table)
                    .setItem(
                        Item.newBuilder()
                            .setKey(
                                Key.newBuilder()
                                    .setPartitionKey(partitionKey)
                                    .setSortKey(sortKey)
                                    .build())
                            .setAttributes(ProtoUtils.mapToStruct(attributes))
                            .build())
                    .build())
            .build();

    var responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };

    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(putItemRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify gRPC response contains Errors message
    ItemResponse putItemResponse = responses.get(putItemId.toString());
    assertTrue(putItemResponse.hasErrors(), "Expected to get errors for " + putItemId);
    assertEquals(putItemId.toString(), putItemResponse.getCorrelationId());
    assertEquals(
        2,
        putItemResponse.getErrors().getErrorCount(),
        "Expected to get 2 errors for " + putItemId);
    assertEquals(
        "Partition key cannot be blank", putItemResponse.getErrors().getError(0).getMessage());
    assertEquals("Sort key cannot be blank", putItemResponse.getErrors().getError(1).getMessage());
  }

  @Test
  void transactWriteItemsWithValidationErrors() throws InterruptedException {
    // Create test data
    UUID transactWriteItemsId = UUID.randomUUID();

    // Create a Key
    Key key1 =
        Key.newBuilder().setPartitionKey("" + PARTITION_SORT_KEY_SEPARATOR).setSortKey("").build();

    // Create attributes for the item
    Struct.Builder attributes1 = Struct.newBuilder();
    attributes1.putFields("name", Value.newBuilder().setStringValue("Test Item").build());
    attributes1.putFields("price", Value.newBuilder().setNumberValue(99.99).build());

    // Create an Item
    Item item1 = Item.newBuilder().setKey(key1).setAttributes(attributes1.build()).build();

    // Create PutItem operation
    String table1 = "table1";
    ItemRequest.PutItem putItem =
        ItemRequest.PutItem.newBuilder().setTable(table1).setItem(item1).build();

    Key key2 =
        Key.newBuilder().setPartitionKey("").setSortKey("" + PARTITION_SORT_KEY_SEPARATOR).build();

    // Create attributes for the item
    Struct.Builder attributes2 = Struct.newBuilder();
    attributes2.putFields("name", Value.newBuilder().setStringValue("Test Item").build());
    attributes2.putFields("price", Value.newBuilder().setNumberValue(99.99).build());

    // Create an Item
    Item item2 = Item.newBuilder().setKey(key2).setAttributes(attributes2.build()).build();
    // Update an Item
    String table2 = "table2";
    ItemRequest.UpdateItem updateItem =
        ItemRequest.UpdateItem.newBuilder().setTable(table2).setItem(item2).build();

    // Create DeleteItem operation
    Key key3 =
        Key.newBuilder().setPartitionKey("" + PARTITION_SORT_KEY_SEPARATOR).setSortKey("").build();
    String table3 = "table3";
    ItemRequest.DeleteItem deleteItem =
        ItemRequest.DeleteItem.newBuilder().setTable(table3).setKey(key3).build();

    // Create TransactWriteItems with multiple operations
    ItemRequest.TransactWriteItems transactWriteItems =
        ItemRequest.TransactWriteItems.newBuilder()
            .addItems(ItemRequest.TransactWriteItem.newBuilder().setPut(putItem).build())
            .addItems(ItemRequest.TransactWriteItem.newBuilder().setUpdate(updateItem).build())
            .addItems(ItemRequest.TransactWriteItem.newBuilder().setDelete(deleteItem).build())
            .build();

    // Create the main ItemRequest
    ItemRequest request =
        ItemRequest.newBuilder()
            .setCorrelationId(transactWriteItemsId.toString())
            .setTransactWriteItems(transactWriteItems)
            .build();

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    StreamObserver<ItemResponse> responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };
    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(request);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));
    // verify gRPC response contains Errors message
    ItemResponse transactWriteItemsResponse = responses.get(transactWriteItemsId.toString());
    assertTrue(
        transactWriteItemsResponse.hasErrors(),
        "Expected to get errors for " + transactWriteItemsId);
    assertEquals(transactWriteItemsId.toString(), transactWriteItemsResponse.getCorrelationId());
    assertEquals(
        6,
        transactWriteItemsResponse.getErrors().getErrorCount(),
        "Expected to get 6 errors for " + transactWriteItemsId);
    assertEquals(
        "Partition key cannot contain character U+001F",
        transactWriteItemsResponse.getErrors().getError(0).getMessage());
    assertEquals(
        "Sort key cannot be blank",
        transactWriteItemsResponse.getErrors().getError(1).getMessage());
    assertEquals(
        "Partition key cannot be blank",
        transactWriteItemsResponse.getErrors().getError(2).getMessage());
    assertEquals(
        "Sort key cannot contain character U+001F",
        transactWriteItemsResponse.getErrors().getError(3).getMessage());
    assertEquals(
        "Partition key cannot contain character U+001F",
        transactWriteItemsResponse.getErrors().getError(4).getMessage());
    assertEquals(
        "Sort key cannot be blank",
        transactWriteItemsResponse.getErrors().getError(5).getMessage());
  }

  @Test
  void queryWithValidationErrors() throws RocksDBException, InterruptedException {
    UUID queryId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "";
    String sortKey = "";

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    ItemRequest queryRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(queryId.toString())
            .setQuery(
                ItemRequest.Query.newBuilder()
                    .setTable(table)
                    .setPartitionKey(partitionKey)
                    .setLimit(10)
                    .setSortKeyRange(
                        ItemRequest.SortKeyRange.newBuilder()
                            .setStart(
                                ItemRequest.RangeBoundary.newBuilder()
                                    .setType(ItemRequest.RangeType.INCLUSIVE)
                                    .setValue(sortKey)
                                    .build())
                            .setEnd(
                                ItemRequest.RangeBoundary.newBuilder()
                                    .setType(ItemRequest.RangeType.INCLUSIVE)
                                    .setValue(sortKey + PARTITION_SORT_KEY_SEPARATOR)
                                    .build())
                            .build())
                    .build())
            .build();

    var responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };

    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(queryRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify gRPC response contains Errors message
    ItemResponse queryResponse = responses.get(queryId.toString());
    assertTrue(queryResponse.hasErrors(), "Expected to get errors for " + queryId);
    assertEquals(queryId.toString(), queryResponse.getCorrelationId());
    assertEquals(3, queryResponse.getErrors().getErrorCount());
    assertEquals(
        "Partition key cannot be blank", queryResponse.getErrors().getError(0).getMessage());
    assertEquals("Sort key cannot be blank", queryResponse.getErrors().getError(1).getMessage());
    assertEquals(
        "Sort key cannot contain character U+001F",
        queryResponse.getErrors().getError(2).getMessage());
  }

  @Test
  void queryWithSortKeyRangeEmpty() throws RocksDBException, InterruptedException {
    UUID queryId = UUID.randomUUID();
    String table = "table";
    String partitionKey = "";

    CountDownLatch latch = new CountDownLatch(1);
    Map<String, ItemResponse> responses = new HashMap<>();

    ItemRequest queryRequest =
        ItemRequest.newBuilder()
            .setCorrelationId(queryId.toString())
            .setQuery(
                ItemRequest.Query.newBuilder()
                    .setTable(table)
                    .setPartitionKey(partitionKey)
                    .setLimit(10)
                    .setSortKeyRange(ItemRequest.SortKeyRange.newBuilder().build())
                    .build())
            .build();

    var responseObserver =
        new StreamObserver<ItemResponse>() {
          @Override
          public void onNext(ItemResponse itemResponse) {
            responses.put(itemResponse.getCorrelationId(), itemResponse);
            latch.countDown();
          }

          @Override
          public void onError(Throwable throwable) {
            fail("onError should not be called");
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        };

    StreamObserver<ItemRequest> requestObserver = asyncStub.processItems(responseObserver);
    requestObserver.onNext(queryRequest);
    requestObserver.onCompleted();

    assertTrue(latch.await(1, TimeUnit.SECONDS));

    // verify gRPC response contains Errors message
    ItemResponse queryResponse = responses.get(queryId.toString());
    assertTrue(queryResponse.hasErrors(), "Expected to get errors for " + queryId);
    assertEquals(queryId.toString(), queryResponse.getCorrelationId());
    assertEquals(1, queryResponse.getErrors().getErrorCount());
    assertEquals(
        "When set SortKeyRange must have at least one boundary",
        queryResponse.getErrors().getError(0).getMessage());
  }

  @ParameterizedTest
  @MethodSource("invalidTableRequests")
  void invalidTableRejectsSingleOperation(ItemRequest request, String message)
      throws InterruptedException {
    // when
    List<ItemResponse> responses = processItems(request);

    // then
    assertErrors(responses, request.getCorrelationId(), message);
    verifyNoInteractions(roxDB);
  }

  @Test
  void transactWriteItemsReportsEveryInvalidTableInOrderWithoutCallingRoxDB()
      throws InterruptedException {
    // given: a valid prefix, then invalid tables around a valid one, every operation kind
    ItemRequest request =
        ItemRequest.newBuilder()
            .setCorrelationId("transact")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.PutItem.newBuilder()
                                    .setTable("users")
                                    .setItem(validItem())))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.PutItem.newBuilder()
                                    .setTable("ab")
                                    .setItem(validItem())))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.PutItem.newBuilder()
                                    .setTable("users")
                                    .setItem(validItem())))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setUpdate(
                                ItemRequest.UpdateItem.newBuilder()
                                    .setTable("Default")
                                    .setItem(validItem())))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.DeleteItem.newBuilder()
                                    .setTable("x y")
                                    .setKey(validKey()))))
            .build();

    // when
    List<ItemResponse> responses = processItems(request);

    // then
    assertErrors(
        responses,
        "transact",
        TABLE_PATTERN_MESSAGE,
        TABLE_RESERVED_MESSAGE,
        TABLE_PATTERN_MESSAGE);
    verifyNoInteractions(roxDB);
  }

  @Test
  void putItemWithInvalidTableAndInvalidKeyReportsBothErrorsInOrderWithoutCallingRoxDB()
      throws InterruptedException {
    // given: invalid table and a blank partition key, valid sort key
    ItemRequest request =
        ItemRequest.newBuilder()
            .setCorrelationId("put")
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable("ab")
                    .setItem(
                        Item.newBuilder()
                            .setKey(Key.newBuilder().setPartitionKey("").setSortKey("sk1"))))
            .build();

    // when
    List<ItemResponse> responses = processItems(request);

    // then: table errors come first, then key errors
    assertErrors(responses, "put", TABLE_PATTERN_MESSAGE, "Partition key cannot be blank");
    verifyNoInteractions(roxDB);
  }

  @Test
  void transactionReportsTablesBeforeKeys() throws InterruptedException {
    // given: a blank partition key on a valid table, an invalid table with a blank sort key,
    // and a reserved table with a valid key
    ItemRequest request =
        ItemRequest.newBuilder()
            .setCorrelationId("transact")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setUpdate(
                                ItemRequest.UpdateItem.newBuilder()
                                    .setTable("users")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(
                                                Key.newBuilder()
                                                    .setPartitionKey("")
                                                    .setSortKey("sk1")))))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.PutItem.newBuilder()
                                    .setTable("ab")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(
                                                Key.newBuilder()
                                                    .setPartitionKey("pk1")
                                                    .setSortKey("")))))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.DeleteItem.newBuilder()
                                    .setTable("Default")
                                    .setKey(validKey()))))
            .build();

    // when
    List<ItemResponse> responses = processItems(request);

    // then: both table errors precede both key errors
    assertErrors(
        responses,
        "transact",
        TABLE_PATTERN_MESSAGE,
        TABLE_RESERVED_MESSAGE,
        "Partition key cannot be blank",
        "Sort key cannot be blank");
    verifyNoInteractions(roxDB);
  }

  @Test
  void unsetOperationsAndMalformedValuesReturnInvalidArgumentAndKeepStreamOpen()
      throws InterruptedException, RocksDBException {
    when(roxDB.getItem(eq("users"), any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class)))
        .thenReturn(null);

    ItemRequest unsetOperation = ItemRequest.newBuilder().setCorrelationId("unset").build();
    ItemRequest unsetTransactionItem =
        ItemRequest.newBuilder()
            .setCorrelationId("unset-item")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(ItemRequest.TransactWriteItem.newBuilder()))
            .build();
    ItemRequest badValue =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-val")
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable("users")
                    .setItem(
                        Item.newBuilder()
                            .setKey(validKey())
                            .setAttributes(
                                Struct.newBuilder()
                                    .putFields("x", Value.newBuilder().build())
                                    .build())))
            .build();
    ItemRequest validGet = getRequest("ok-after", "users");

    List<ItemResponse> responses =
        processItems(unsetOperation, unsetTransactionItem, badValue, validGet);
    assertEquals(4, responses.size());

    assertEquals("unset", responses.get(0).getCorrelationId());
    assertEquals(
        Status.Code.INVALID_ARGUMENT.value(), responses.get(0).getErrors().getError(0).getCode());
    assertEquals("Operation not set", responses.get(0).getErrors().getError(0).getMessage());

    assertEquals("unset-item", responses.get(1).getCorrelationId());
    assertEquals(
        Status.Code.INVALID_ARGUMENT.value(), responses.get(1).getErrors().getError(0).getCode());
    assertEquals("Invalid operation", responses.get(1).getErrors().getError(0).getMessage());

    assertEquals("bad-val", responses.get(2).getCorrelationId());
    assertEquals(
        Status.Code.INVALID_ARGUMENT.value(), responses.get(2).getErrors().getError(0).getCode());
    assertTrue(responses.get(2).getErrors().getError(0).getMessage().contains("Unsupported value"));

    assertEquals("ok-after", responses.get(3).getCorrelationId());
    assertTrue(responses.get(3).hasGetItemResponse());
  }

  @Test
  void clientOnErrorDoesNotEchoOnErrorBackToResponseObserver() {
    RoxDBGrpcService service = new RoxDBGrpcService(roxDB);
    @SuppressWarnings("unchecked")
    StreamObserver<ItemResponse> responseObserver = mock(StreamObserver.class);
    StreamObserver<ItemRequest> requestObserver = service.processItems(responseObserver);

    requestObserver.onError(Status.CANCELLED.asRuntimeException());
    requestObserver.onError(Status.UNAVAILABLE.asRuntimeException());
    // Subsequent events after client error are safely ignored
    requestObserver.onNext(getRequest("ignored", "users"));
    requestObserver.onCompleted();

    verifyNoInteractions(responseObserver);
    verifyNoInteractions(roxDB);
  }

  // table names rejected by a single operation, each with a valid key and a positive limit
  static Stream<Arguments> invalidTableRequests() {
    return Stream.of(
        Arguments.of(putRequest("put-blank", ""), TABLE_PATTERN_MESSAGE),
        Arguments.of(putRequest("put-reserved", "Default"), TABLE_RESERVED_MESSAGE),
        Arguments.of(updateRequest("update", "ab"), TABLE_PATTERN_MESSAGE),
        Arguments.of(getRequest("get-accented", "café"), TABLE_PATTERN_MESSAGE),
        Arguments.of(getRequest("get-long", "a".repeat(256)), TABLE_PATTERN_MESSAGE),
        Arguments.of(deleteRequest("delete", "x y"), TABLE_PATTERN_MESSAGE),
        Arguments.of(queryRequest("query", "Default"), TABLE_RESERVED_MESSAGE));
  }

  private static ItemRequest putRequest(String correlationId, String table) {
    return ItemRequest.newBuilder()
        .setCorrelationId(correlationId)
        .setPutItem(
            ItemRequest.PutItem.newBuilder()
                .setTable(table)
                .setItem(
                    Item.newBuilder()
                        .setKey(Key.newBuilder().setPartitionKey("pk1").setSortKey("sk1"))))
        .build();
  }

  private static ItemRequest updateRequest(String correlationId, String table) {
    return ItemRequest.newBuilder()
        .setCorrelationId(correlationId)
        .setUpdateItem(ItemRequest.UpdateItem.newBuilder().setTable(table).setItem(validItem()))
        .build();
  }

  private static ItemRequest getRequest(String correlationId, String table) {
    return ItemRequest.newBuilder()
        .setCorrelationId(correlationId)
        .setGetItem(ItemRequest.GetItem.newBuilder().setTable(table).setKey(validKey()))
        .build();
  }

  private static ItemRequest deleteRequest(String correlationId, String table) {
    return ItemRequest.newBuilder()
        .setCorrelationId(correlationId)
        .setDeleteItem(ItemRequest.DeleteItem.newBuilder().setTable(table).setKey(validKey()))
        .build();
  }

  private static ItemRequest queryRequest(String correlationId, String table) {
    return ItemRequest.newBuilder()
        .setCorrelationId(correlationId)
        .setQuery(
            ItemRequest.Query.newBuilder().setTable(table).setPartitionKey("pk1").setLimit(10))
        .build();
  }

  // sends the requests on one stream, completes it and returns the responses in arrival order
  private List<ItemResponse> processItems(ItemRequest... requests) throws InterruptedException {
    List<ItemResponse> responses = new ArrayList<>();
    CountDownLatch completed = new CountDownLatch(1);
    StreamObserver<ItemRequest> requestObserver =
        asyncStub.processItems(
            new StreamObserver<ItemResponse>() {
              @Override
              public void onNext(ItemResponse itemResponse) {
                responses.add(itemResponse);
              }

              @Override
              public void onError(Throwable throwable) {
                fail("onError should not be called", throwable);
              }

              @Override
              public void onCompleted() {
                completed.countDown();
              }
            });
    for (ItemRequest request : requests) {
      requestObserver.onNext(request);
    }
    requestObserver.onCompleted();
    assertTrue(completed.await(5, TimeUnit.SECONDS));
    return responses;
  }

  // sends the request on its own stream and returns the error that closes it
  private StatusRuntimeException processItemsExpectingError(ItemRequest request)
      throws InterruptedException {
    AtomicReference<Throwable> error = new AtomicReference<>();
    CountDownLatch failed = new CountDownLatch(1);
    StreamObserver<ItemRequest> requestObserver =
        asyncStub.processItems(
            new StreamObserver<ItemResponse>() {
              @Override
              public void onNext(ItemResponse itemResponse) {
                fail("onNext should not be called");
              }

              @Override
              public void onError(Throwable throwable) {
                error.set(throwable);
                failed.countDown();
              }

              @Override
              public void onCompleted() {
                // no-op
              }
            });
    requestObserver.onNext(request);
    requestObserver.onCompleted();
    assertTrue(failed.await(5, TimeUnit.SECONDS));
    return (StatusRuntimeException) error.get();
  }

  // INTERNAL status with the correlation ID and exception class trailers, as in
  // handleRockDBExceptions
  private static void assertInternalError(
      StatusRuntimeException error, String correlationId, Class<?> exceptionClass) {
    assertEquals(Status.INTERNAL.getCode(), error.getStatus().getCode());
    assertEquals("Internal server error", error.getStatus().getDescription());
    assertEquals(
        correlationId,
        error
            .getTrailers()
            .get(Metadata.Key.of("correlationId", Metadata.ASCII_STRING_MARSHALLER)));
    assertEquals(
        exceptionClass.getCanonicalName(),
        error.getTrailers().get(Metadata.Key.of("exception", Metadata.ASCII_STRING_MARSHALLER)));
  }

  private static Item validItem() {
    return Item.newBuilder().setKey(validKey()).build();
  }

  private static Key validKey() {
    return Key.newBuilder().setPartitionKey("pk1").setSortKey("sk1").build();
  }

  @Test
  void conditionalOperationsDelegateAndValidateConditions() throws Exception {
    Struct params =
        Struct.newBuilder()
            .putFields("expected", Value.newBuilder().setStringValue("OPEN").build())
            .build();

    // PutItem with condition
    ItemRequest putReq =
        ItemRequest.newBuilder()
            .setCorrelationId("c-put")
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable("users")
                    .setItem(validItem())
                    .setConditionExpression("status == params.expected")
                    .setConditionParams(params))
            .build();
    // UpdateItem with condition
    ItemRequest updateReq =
        ItemRequest.newBuilder()
            .setCorrelationId("c-upd")
            .setUpdateItem(
                ItemRequest.UpdateItem.newBuilder()
                    .setTable("users")
                    .setItem(validItem())
                    .setConditionExpression("item_exists()"))
            .build();
    // DeleteItem with condition
    ItemRequest deleteReq =
        ItemRequest.newBuilder()
            .setCorrelationId("c-del")
            .setDeleteItem(
                ItemRequest.DeleteItem.newBuilder()
                    .setTable("users")
                    .setKey(validKey())
                    .setConditionExpression("status == 'OLD'"))
            .build();
    // TransactWriteItems with conditions
    ItemRequest txReq =
        ItemRequest.newBuilder()
            .setCorrelationId("c-tx")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder().setPut(putReq.getPutItem()))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setUpdate(updateReq.getUpdateItem()))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setDelete(deleteReq.getDeleteItem())))
            .build();

    TransactionContext txCtx = mock(TransactionContext.class);
    doAnswer(
            invocation -> {
              TransactionOperations ops = invocation.getArgument(0);
              ops.doInTransaction(txCtx);
              return null;
            })
        .when(roxDB)
        .executeTransaction(any(TransactionOperations.class));

    List<ItemResponse> responses = processItems(putReq, updateReq, deleteReq, txReq);
    assertEquals(4, responses.size());
    assertTrue(responses.get(0).hasPutItemResponse());
    assertTrue(responses.get(1).hasUpdateItemResponse());
    assertTrue(responses.get(2).hasDeleteItemResponse());
    assertTrue(responses.get(3).hasTransactWriteItemsResponse());

    verify(roxDB)
        .putItem(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class),
            eq(Condition.of("status == params.expected", Map.of("expected", "OPEN"))));
    verify(roxDB)
        .updateItem(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class),
            eq(Condition.of("item_exists()")));
    verify(roxDB)
        .deleteItem(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class),
            eq(Condition.of("status == 'OLD'")));
    verify(txCtx)
        .put(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class),
            eq(Condition.of("status == params.expected", Map.of("expected", "OPEN"))));
    verify(txCtx)
        .update(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Item.class),
            eq(Condition.of("item_exists()")));
    verify(txCtx)
        .delete(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class),
            eq(Condition.of("status == 'OLD'")));
  }

  @Test
  void orphanConditionParamsAndConditionCheckFailureReturnErrors() throws Exception {
    Struct params =
        Struct.newBuilder()
            .putFields("expected", Value.newBuilder().setNumberValue(1.0).build())
            .build();
    ItemRequest orphanParamsReq =
        ItemRequest.newBuilder()
            .setCorrelationId("orphan-params")
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable("users")
                    .setItem(validItem())
                    .setConditionParams(params))
            .build();
    ItemRequest invalidTxCondition =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-tx-cond")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.DeleteItem.newBuilder()
                                    .setTable("users")
                                    .setKey(validKey())
                                    .setConditionExpression("   "))))
            .build();
    assertErrors(
        processItems(orphanParamsReq),
        "orphan-params",
        "Condition parameters require a condition expression");
    assertErrors(
        processItems(invalidTxCondition), "bad-tx-cond", "Condition expression cannot be empty");

    // Verify table -> key -> condition ordering and zero RoxDB interaction on validation error
    ItemRequest multiErrorReq =
        ItemRequest.newBuilder()
            .setCorrelationId("multi-err")
            .setPutItem(
                ItemRequest.PutItem.newBuilder()
                    .setTable("Default")
                    .setItem(
                        Item.newBuilder()
                            .setKey(Key.newBuilder().setPartitionKey("").setSortKey("sk1")))
                    .setConditionExpression("   "))
            .build();
    assertErrors(
        processItems(multiErrorReq),
        "multi-err",
        TABLE_RESERVED_MESSAGE,
        "Partition key cannot be blank",
        "Condition expression cannot be empty");

    // Verify multi-item TransactWriteItems reports table -> key -> condition errors in order
    ItemRequest multiTxErrorReq =
        ItemRequest.newBuilder()
            .setCorrelationId("multi-tx-err")
            .setTransactWriteItems(
                ItemRequest.TransactWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.PutItem.newBuilder()
                                    .setTable("Default")
                                    .setItem(validItem())
                                    .setConditionExpression("size(+)")))
                    .addItems(
                        ItemRequest.TransactWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.DeleteItem.newBuilder()
                                    .setTable("users")
                                    .setKey(Key.newBuilder().setPartitionKey("").setSortKey("sk1"))
                                    .setConditionExpression("   "))))
            .build();
    assertErrors(
        processItems(multiTxErrorReq),
        "multi-tx-err",
        TABLE_RESERVED_MESSAGE,
        "Partition key cannot be blank",
        "Invalid condition expression: unexpected ')'",
        "Condition expression cannot be empty");
    verifyNoInteractions(roxDB);

    doThrow(
            new ConditionCheckFailedException(
                "users",
                new com.github.lukaszbudnik.roxdb.rocksdb.Key("pk1", "sk1"),
                "item_exists()"))
        .when(roxDB)
        .deleteItem(
            eq("users"),
            any(com.github.lukaszbudnik.roxdb.rocksdb.Key.class),
            eq(Condition.of("item_exists()")));
    ItemRequest failingDelete =
        ItemRequest.newBuilder()
            .setCorrelationId("cond-fail")
            .setDeleteItem(
                ItemRequest.DeleteItem.newBuilder()
                    .setTable("users")
                    .setKey(validKey())
                    .setConditionExpression("item_exists()"))
            .build();
    List<ItemResponse> responses = processItems(failingDelete);
    assertEquals(1, responses.size());
    assertEquals("cond-fail", responses.get(0).getCorrelationId());
    assertTrue(responses.get(0).hasErrors());
    assertEquals(
        Status.Code.FAILED_PRECONDITION.value(),
        responses.get(0).getErrors().getError(0).getCode());
  }

  // exactly one response for correlationId, carrying these messages in order, each with
  // INVALID_ARGUMENT (code 3)
  private static void assertErrors(
      List<ItemResponse> responses, String correlationId, String... messages) {
    assertEquals(1, responses.size());
    ItemResponse response = responses.get(0);
    assertEquals(correlationId, response.getCorrelationId());
    assertTrue(response.hasErrors(), () -> "Expected Errors in " + response);
    List<ItemResponse.Error> errors = response.getErrors().getErrorList();
    assertEquals(List.of(messages), errors.stream().map(ItemResponse.Error::getMessage).toList());
    errors.forEach(error -> assertEquals(Status.Code.INVALID_ARGUMENT.value(), error.getCode()));
  }

  @Test
  void queryOmittedLimitDelegatesZeroAndNegativeLimitReturnsErrorsKeepingStreamOpen()
      throws Exception {
    when(roxDB.query(eq("users"), eq("pk1"), eq(0), eq(Optional.empty()), eq(false)))
        .thenReturn(new QueryResult(List.of(), Optional.empty()));

    ItemRequest negativeLimit =
        ItemRequest.newBuilder()
            .setCorrelationId("neg-limit")
            .setQuery(
                ItemRequest.Query.newBuilder()
                    .setTable("users")
                    .setPartitionKey("pk1")
                    .setLimit(-1))
            .build();
    ItemRequest omittedLimit =
        ItemRequest.newBuilder()
            .setCorrelationId("zero-limit")
            .setQuery(ItemRequest.Query.newBuilder().setTable("users").setPartitionKey("pk1"))
            .build();

    List<ItemResponse> responses = processItems(negativeLimit, omittedLimit);
    assertEquals(2, responses.size());

    // verify gRPC response contains Errors message
    ItemResponse errResp = responses.get(0);
    assertEquals("neg-limit", errResp.getCorrelationId());
    assertTrue(errResp.hasErrors());
    assertEquals(1, errResp.getErrors().getErrorCount());
    assertEquals(Status.Code.INVALID_ARGUMENT.value(), errResp.getErrors().getError(0).getCode());
    assertEquals("Query limit cannot be negative", errResp.getErrors().getError(0).getMessage());

    ItemResponse okResp = responses.get(1);
    assertEquals("zero-limit", okResp.getCorrelationId());
    assertTrue(okResp.hasQueryResponse());
    assertEquals(0, okResp.getQueryResponse().getItemsQueryResult().getItemsCount());

    verify(roxDB, times(1)).query(eq("users"), eq("pk1"), eq(0), eq(Optional.empty()), eq(false));
    verifyNoMoreInteractions(roxDB);
  }

  @Test
  void reverseQueryWithLastEvaluatedKeyAndDeleteByPartition() throws Exception {
    com.github.lukaszbudnik.roxdb.rocksdb.Key cursor =
        new com.github.lukaszbudnik.roxdb.rocksdb.Key("pk1", "sk2");
    when(roxDB.query(eq("users"), eq("pk1"), eq(2), eq(Optional.empty()), eq(true)))
        .thenReturn(
            new QueryResult(
                List.of(
                    new com.github.lukaszbudnik.roxdb.rocksdb.Item(
                        new com.github.lukaszbudnik.roxdb.rocksdb.Key("pk1", "sk3"),
                        Map.of("v", 3.0)),
                    new com.github.lukaszbudnik.roxdb.rocksdb.Item(cursor, Map.of("v", 2.0))),
                Optional.of(cursor)));

    ItemRequest revReq =
        ItemRequest.newBuilder()
            .setCorrelationId("rev")
            .setQuery(
                ItemRequest.Query.newBuilder()
                    .setTable("users")
                    .setPartitionKey("pk1")
                    .setLimit(2)
                    .setReverse(true))
            .build();
    ItemRequest delReq =
        ItemRequest.newBuilder()
            .setCorrelationId("del-part")
            .setDeleteByPartition(
                ItemRequest.DeleteByPartition.newBuilder().setTable("users").setPartitionKey("pk1"))
            .build();
    ItemRequest invalidDelReq =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-del-part")
            .setDeleteByPartition(
                ItemRequest.DeleteByPartition.newBuilder().setTable("ab").setPartitionKey(""))
            .build();

    List<ItemResponse> responses = processItems(revReq, delReq, invalidDelReq);
    assertEquals(3, responses.size());

    ItemResponse.QueryResponse qResp = responses.get(0).getQueryResponse();
    assertEquals(2, qResp.getItemsQueryResult().getItemsCount());
    assertTrue(qResp.hasLastEvaluatedKey());
    assertEquals("pk1", qResp.getLastEvaluatedKey().getPartitionKey());
    assertEquals("sk2", qResp.getLastEvaluatedKey().getSortKey());

    assertTrue(responses.get(1).hasDeleteByPartitionResponse());
    assertEquals("pk1", responses.get(1).getDeleteByPartitionResponse().getPartitionKey());

    assertTrue(responses.get(2).hasErrors());
    assertEquals(2, responses.get(2).getErrors().getErrorCount());
    assertEquals(TABLE_PATTERN_MESSAGE, responses.get(2).getErrors().getError(0).getMessage());
    assertEquals(
        "Partition key cannot be blank", responses.get(2).getErrors().getError(1).getMessage());

    verify(roxDB).query(eq("users"), eq("pk1"), eq(2), eq(Optional.empty()), eq(true));
    verify(roxDB).deleteByPartition("users", "pk1");
  }

  @Test
  void queryReportsTableKeyAndLimitErrorsInOrder() throws Exception {
    ItemRequest invalid =
        ItemRequest.newBuilder()
            .setCorrelationId("q-multi")
            .setQuery(
                ItemRequest.Query.newBuilder()
                    .setTable("Default")
                    .setPartitionKey("")
                    .setLimit(-10))
            .build();

    assertErrors(
        processItems(invalid),
        "q-multi",
        TABLE_RESERVED_MESSAGE,
        "Partition key cannot be blank",
        "Query limit cannot be negative");
    verifyNoInteractions(roxDB);
  }

  @Test
  void updateRemoveAttributesAndBatchOperationsValidationAndDelegation() throws Exception {
    ItemRequest invalidUpdate =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-upd")
            .setUpdateItem(
                ItemRequest.UpdateItem.newBuilder()
                    .setTable("users")
                    .setItem(
                        Item.newBuilder()
                            .setKey(validKey())
                            .setAttributes(
                                Struct.newBuilder()
                                    .putFields(
                                        "a", Value.newBuilder().setStringValue("1").build())))
                    .addRemoveAttributes("")
                    .addRemoveAttributes("a"))
            .build();
    ItemRequest invalidBatchGet =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-bg")
            .setBatchGetItems(
                ItemRequest.BatchGetItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder()
                            .setTable("ab")
                            .setKey(Key.newBuilder().setPartitionKey("").setSortKey("sk"))))
            .build();
    ItemRequest invalidBatchWrite =
        ItemRequest.newBuilder()
            .setCorrelationId("bad-bw")
            .setBatchWriteItems(
                ItemRequest.BatchWriteItems.newBuilder()
                    .addItems(ItemRequest.BatchWriteItem.newBuilder())
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.BatchPut.newBuilder()
                                    .setTable("users")
                                    .setItem(
                                        Item.newBuilder()
                                            .setKey(validKey())
                                            .setAttributes(
                                                Struct.newBuilder()
                                                    .putFields(
                                                        "bad", Value.newBuilder().build())))))
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.BatchDelete.newBuilder()
                                    .setTable("Default")
                                    .setKey(validKey()))))
            .build();

    assertErrors(
        processItems(invalidUpdate),
        "bad-upd",
        "Attribute name in remove_attributes cannot be empty",
        "Cannot update and remove the same attribute in one UpdateItem: a");
    assertErrors(
        processItems(invalidBatchGet),
        "bad-bg",
        TABLE_PATTERN_MESSAGE,
        "Partition key cannot be blank");
    assertErrors(
        processItems(invalidBatchWrite),
        "bad-bw",
        "Invalid batch write operation",
        TABLE_RESERVED_MESSAGE,
        "Unsupported value type: KIND_NOT_SET");

    verifyNoInteractions(roxDB);

    // Valid requests delegate accurately to RoxDB (including remove_attributes, BatchGet,
    // BatchPut, and BatchDelete)
    com.github.lukaszbudnik.roxdb.rocksdb.Key modelKey =
        new com.github.lukaszbudnik.roxdb.rocksdb.Key("pk1", "sk1");
    com.github.lukaszbudnik.roxdb.rocksdb.Key deleteKey =
        new com.github.lukaszbudnik.roxdb.rocksdb.Key("pk2", "sk2");
    when(roxDB.batchGetItems(List.of(new TableKey("users", modelKey))))
        .thenReturn(List.of(new BatchGetResult("users", modelKey, null)));
    when(roxDB.batchWriteItems(any())).thenReturn(List.of(modelKey, deleteKey));

    ItemRequest validUpdate =
        ItemRequest.newBuilder()
            .setCorrelationId("ok-upd")
            .setUpdateItem(
                ItemRequest.UpdateItem.newBuilder()
                    .setTable("users")
                    .setItem(
                        Item.newBuilder()
                            .setKey(validKey())
                            .setAttributes(
                                Struct.newBuilder()
                                    .putFields(
                                        "a", Value.newBuilder().setStringValue("1").build())))
                    .addRemoveAttributes("old"))
            .build();
    ItemRequest validBatchGet =
        ItemRequest.newBuilder()
            .setCorrelationId("ok-bg")
            .setBatchGetItems(
                ItemRequest.BatchGetItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchGetItem.newBuilder().setTable("users").setKey(validKey())))
            .build();
    ItemRequest validBatchWrite =
        ItemRequest.newBuilder()
            .setCorrelationId("ok-bw")
            .setBatchWriteItems(
                ItemRequest.BatchWriteItems.newBuilder()
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setPut(
                                ItemRequest.BatchPut.newBuilder()
                                    .setTable("users")
                                    .setItem(validItem())))
                    .addItems(
                        ItemRequest.BatchWriteItem.newBuilder()
                            .setDelete(
                                ItemRequest.BatchDelete.newBuilder()
                                    .setTable("orders")
                                    .setKey(
                                        Key.newBuilder()
                                            .setPartitionKey("pk2")
                                            .setSortKey("sk2")))))
            .build();

    List<ItemResponse> okResponses = processItems(validUpdate, validBatchGet, validBatchWrite);
    assertEquals(3, okResponses.size());
    assertTrue(okResponses.get(0).hasUpdateItemResponse());
    assertTrue(okResponses.get(1).getBatchGetItemsResponse().getResults(0).hasItemNotFound());
    assertEquals(2, okResponses.get(2).getBatchWriteItemsResponse().getModifiedKeysCount());

    verify(roxDB)
        .updateItem(
            eq("users"),
            eq(new com.github.lukaszbudnik.roxdb.rocksdb.Item(modelKey, Map.of("a", "1"))),
            eq(List.of("old")),
            eq(null));
    verify(roxDB).batchGetItems(List.of(new TableKey("users", modelKey)));
    verify(roxDB)
        .batchWriteItems(
            List.of(
                new BatchWriteOperation.Put(
                    "users", new com.github.lukaszbudnik.roxdb.rocksdb.Item(modelKey, Map.of())),
                new BatchWriteOperation.Delete("orders", deleteKey)));
  }
}
