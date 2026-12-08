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
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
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
