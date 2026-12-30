package com.github.lukaszbudnik.roxdb.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.github.lukaszbudnik.roxdb.application.RoxDBConfig;
import com.github.lukaszbudnik.roxdb.rocksdb.RoxDB;
import com.github.lukaszbudnik.roxdb.v1.RoxDBGrpc;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HealthServiceTest {

  private Server server;
  private ManagedChannel channel;
  private HealthStatusManager healthStatusManager;

  @BeforeEach
  void setUp() throws IOException {
    String serverName = InProcessServerBuilder.generateName();
    healthStatusManager = new HealthStatusManager();
    server =
        InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .addService(healthStatusManager.getHealthService())
            .build()
            .start();
    channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
  }

  @Test
  void check() {
    HealthGrpc.HealthBlockingStub healthStub = HealthGrpc.newBlockingStub(channel);
    String service = RoxDBGrpc.getServiceDescriptor().getName();

    healthStatusManager.setStatus(
        HealthStatusManager.SERVICE_NAME_ALL_SERVICES, HealthCheckResponse.ServingStatus.SERVING);
    healthStatusManager.setStatus(service, HealthCheckResponse.ServingStatus.SERVING);

    HealthCheckResponse serviceResp =
        healthStub.check(HealthCheckRequest.newBuilder().setService(service).build());
    assertEquals(HealthCheckResponse.ServingStatus.SERVING, serviceResp.getStatus());

    HealthCheckResponse overallResp =
        healthStub.check(HealthCheckRequest.newBuilder().setService("").build());
    assertEquals(HealthCheckResponse.ServingStatus.SERVING, overallResp.getStatus());

    StatusRuntimeException unknownErr =
        assertThrows(
            StatusRuntimeException.class,
            () -> healthStub.check(HealthCheckRequest.newBuilder().setService("unknown").build()));
    assertEquals(Status.Code.NOT_FOUND, unknownErr.getStatus().getCode());
  }

  @Test
  void watchStreamsServingThenNotServing() throws InterruptedException {
    HealthGrpc.HealthStub asyncHealth = HealthGrpc.newStub(channel);
    healthStatusManager.setStatus(
        HealthStatusManager.SERVICE_NAME_ALL_SERVICES, HealthCheckResponse.ServingStatus.SERVING);

    List<HealthCheckResponse.ServingStatus> statuses = new CopyOnWriteArrayList<>();
    CountDownLatch first = new CountDownLatch(1);
    CountDownLatch second = new CountDownLatch(2);

    asyncHealth.watch(
        HealthCheckRequest.newBuilder().setService("").build(),
        new StreamObserver<>() {
          @Override
          public void onNext(HealthCheckResponse value) {
            statuses.add(value.getStatus());
            first.countDown();
            second.countDown();
          }

          @Override
          public void onError(Throwable t) {
            // no-op
          }

          @Override
          public void onCompleted() {
            // no-op
          }
        });

    assertTrue(first.await(2, TimeUnit.SECONDS));
    healthStatusManager.setStatus(
        HealthStatusManager.SERVICE_NAME_ALL_SERVICES,
        HealthCheckResponse.ServingStatus.NOT_SERVING);
    assertTrue(second.await(2, TimeUnit.SECONDS));
    assertEquals(
        List.of(
            HealthCheckResponse.ServingStatus.SERVING,
            HealthCheckResponse.ServingStatus.NOT_SERVING),
        statuses);
  }

  @Test
  void roxDbServerSetsOverallAndNamedServiceStatusAndNotifiesWatchersOnStop(@TempDir Path tempDir)
      throws Exception {
    RoxDBConfig config = new RoxDBConfig(50059, tempDir.toString(), "", "", "", "");
    RoxDBServer roxDBServer = new RoxDBServer(config, new RoxDBGrpcService(mock(RoxDB.class)));
    assertEquals(HealthCheckResponse.ServingStatus.NOT_SERVING, roxDBServer.getServiceStatus());

    roxDBServer.start();
    ManagedChannel serverChannel =
        io.grpc.ManagedChannelBuilder.forAddress("localhost", 50059).usePlaintext().build();
    try {
      HealthGrpc.HealthBlockingStub blocking = HealthGrpc.newBlockingStub(serverChannel);
      assertEquals(
          HealthCheckResponse.ServingStatus.SERVING,
          blocking.check(HealthCheckRequest.newBuilder().setService("").build()).getStatus());
      assertEquals(
          HealthCheckResponse.ServingStatus.SERVING,
          blocking
              .check(
                  HealthCheckRequest.newBuilder()
                      .setService(RoxDBGrpc.getServiceDescriptor().getName())
                      .build())
              .getStatus());

      List<HealthCheckResponse.ServingStatus> watched = new CopyOnWriteArrayList<>();
      CountDownLatch gotServing = new CountDownLatch(1);
      CountDownLatch gotNotServing = new CountDownLatch(2);
      io.grpc.Context.CancellableContext watchContext =
          io.grpc.Context.current().withCancellation();
      watchContext.run(() ->
          HealthGrpc.newStub(serverChannel)
              .watch(
                  HealthCheckRequest.newBuilder().setService("").build(),
                  new StreamObserver<>() {
                    @Override
                    public void onNext(HealthCheckResponse value) {
                      watched.add(value.getStatus());
                      gotServing.countDown();
                      gotNotServing.countDown();
                    }

                    @Override
                    public void onError(Throwable t) {
                      // Expected when watchContext is cancelled after NOT_SERVING
                    }

                    @Override
                    public void onCompleted() {
                      // no-op
                    }
                  }));

      assertTrue(gotServing.await(2, TimeUnit.SECONDS));
      java.util.concurrent.CompletableFuture<Void> stopFuture =
          java.util.concurrent.CompletableFuture.runAsync(() -> {
            try {
              roxDBServer.stop();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new RuntimeException(e);
            }
          });
      try {
        assertTrue(gotNotServing.await(2, TimeUnit.SECONDS));
      } finally {
        watchContext.cancel(null);
      }
      stopFuture.get(5, TimeUnit.SECONDS);
      assertEquals(HealthCheckResponse.ServingStatus.NOT_SERVING, roxDBServer.getServiceStatus());
      assertEquals(
          List.of(
              HealthCheckResponse.ServingStatus.SERVING,
              HealthCheckResponse.ServingStatus.NOT_SERVING),
          watched);
    } finally {
      serverChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
      roxDBServer.stop();
    }
  }
}
