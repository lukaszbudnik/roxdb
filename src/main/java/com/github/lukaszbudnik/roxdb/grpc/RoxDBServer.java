package com.github.lukaszbudnik.roxdb.grpc;

import com.github.lukaszbudnik.roxdb.application.RoxDBConfig;
import com.github.lukaszbudnik.roxdb.v1.RoxDBGrpc;
import com.google.common.base.Strings;
import io.grpc.*;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RoxDBServer {
  private static final Logger logger = LoggerFactory.getLogger(RoxDBServer.class);

  private final int port;
  private final RoxDBGrpcService roxDBGrpcService;
  private final Server server;
  private final HealthStatusManager healthStatusManager;
  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private volatile ServingStatus serviceStatus = ServingStatus.NOT_SERVING;

  public RoxDBServer(RoxDBConfig config, RoxDBGrpcService roxDBGrpcService) throws IOException {
    this.port = config.port();
    this.roxDBGrpcService = roxDBGrpcService;
    this.healthStatusManager = new HealthStatusManager();
    setServiceStatus(ServingStatus.NOT_SERVING);

    ServerCredentials serverCredentials = getServerCredentials(config);

    this.server =
        Grpc.newServerBuilderForPort(port, serverCredentials)
            .addService(roxDBGrpcService)
            .addService(healthStatusManager.getHealthService())
            .addService(ProtoReflectionServiceV1.newInstance())
            .build();
  }

  private ServerCredentials getServerCredentials(RoxDBConfig config) throws IOException {
    ServerCredentials serverCredentials;
    if (!Strings.isNullOrEmpty(config.tlsCertificatePath())
        && !Strings.isNullOrEmpty(config.tlsPrivateKeyPath())) {
      TlsServerCredentials.Builder tlsBuilder =
          TlsServerCredentials.newBuilder()
              .keyManager(
                  new File(config.tlsCertificatePath()), new File(config.tlsPrivateKeyPath()));
      if (!Strings.isNullOrEmpty(config.tlsCertificateChainPath())) {
        tlsBuilder.trustManager(new File(config.tlsCertificateChainPath()));
        tlsBuilder.clientAuth(TlsServerCredentials.ClientAuth.REQUIRE);
        logger.info("TLS mutual authentication enabled");
      } else {
        logger.info("TLS enabled");
      }
      serverCredentials = tlsBuilder.build();
    } else {
      serverCredentials = InsecureServerCredentials.create();
      logger.warn("TLS disabled - server will run in plaintext");
    }
    return serverCredentials;
  }

  public void start() throws IOException {
    logger.info("Starting server on port {}", port);

    stopped.set(false);
    server.start();

    setServiceStatus(ServingStatus.SERVING);

    logger.info("Server started, listening on port {}", port);
  }

  public void stop() throws InterruptedException {
    if (!stopped.compareAndSet(false, true)) {
      return;
    }
    logger.info("Initiating graceful shutdown");
    setServiceStatus(ServingStatus.NOT_SERVING);
    healthStatusManager.enterTerminalState();
    server.shutdown();
    try {
      if (!server.awaitTermination(30, TimeUnit.SECONDS)) {
        logger.warn("Server did not terminate in 30 seconds. Forcing shutdown.");
        server.shutdownNow();
      }
    } catch (InterruptedException e) {
      logger.error("Server shutdown interrupted", e);
      server.shutdownNow();
      throw e;
    }
    logger.info("Server shutdown completed");
  }

  public void blockUntilShutdown() throws InterruptedException {
    server.awaitTermination();
  }

  public ServingStatus getServiceStatus() {
    return serviceStatus;
  }

  public void setServiceStatus(ServingStatus servingStatus) {
    String service = RoxDBGrpc.getServiceDescriptor().getName();
    logger.info("Setting {} and overall service status to: {}", service, servingStatus.name());
    this.serviceStatus = servingStatus;
    healthStatusManager.setStatus(HealthStatusManager.SERVICE_NAME_ALL_SERVICES, servingStatus);
    healthStatusManager.setStatus(service, servingStatus);
  }
}
