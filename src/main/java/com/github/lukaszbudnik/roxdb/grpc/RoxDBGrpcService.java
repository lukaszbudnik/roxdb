package com.github.lukaszbudnik.roxdb.grpc;

import com.github.lukaszbudnik.roxdb.condition.Condition;
import com.github.lukaszbudnik.roxdb.condition.ConditionCheckFailedException;
import com.github.lukaszbudnik.roxdb.condition.ConditionExpressionEvaluator;
import com.github.lukaszbudnik.roxdb.rocksdb.*;
import com.github.lukaszbudnik.roxdb.v1.ItemRequest;
import com.github.lukaszbudnik.roxdb.v1.ItemResponse;
import com.github.lukaszbudnik.roxdb.v1.RoxDBGrpc;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.RocksDBException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RoxDBGrpcService extends RoxDBGrpc.RoxDBImplBase {
  private static final Logger logger = LoggerFactory.getLogger(RoxDBGrpcService.class);
  private static final Metadata.Key<String> CORRELATION_ID_METADATA_KEY =
      Metadata.Key.of("correlationId", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> EXCEPTION_METADATA_KEY =
      Metadata.Key.of("exception", Metadata.ASCII_STRING_MARSHALLER);
  private final RoxDB roxDB;

  public RoxDBGrpcService(RoxDB roxDB) {
    this.roxDB = roxDB;
  }

  @Override
  public StreamObserver<ItemRequest> processItems(StreamObserver<ItemResponse> responseObserver) {
    return new StreamObserver<ItemRequest>() {
      private final AtomicBoolean terminated = new AtomicBoolean(false);

      @Override
      public void onNext(ItemRequest itemRequest) {
        if (terminated.get()) {
          return;
        }
        try {
          ItemResponse.Builder responseBuilder =
              ItemResponse.newBuilder().setCorrelationId(itemRequest.getCorrelationId());

          List<ItemResponse.Error> errors =
              validateRequest(itemRequest).stream()
                  .filter(vr -> !vr.valid())
                  .map(vr ->
                      ItemResponse.Error.newBuilder()
                          .setCode(Status.Code.INVALID_ARGUMENT.value())
                          .setMessage(vr.errorMessage())
                          .build())
                  .toList();
          if (!errors.isEmpty()) {
            responseBuilder.setErrors(ItemResponse.Errors.newBuilder().addAllError(errors).build());
          } else {
            executeOperation(itemRequest, responseBuilder);
          }
          responseObserver.onNext(responseBuilder.build());
        } catch (ConditionCheckFailedException e) {
          logger.debug("Conditional check failed: {}", e.getMessage());
          responseObserver.onNext(
              buildErrorResponse(
                  itemRequest.getCorrelationId(),
                  Status.Code.FAILED_PRECONDITION.value(),
                  e.getMessage()));
        } catch (Throwable t) {
          if (terminated.compareAndSet(false, true)) {
            Status status = Status.INTERNAL.withDescription("Internal server error").withCause(t);
            Metadata metadata = new Metadata();
            metadata.put(CORRELATION_ID_METADATA_KEY, itemRequest.getCorrelationId());
            metadata.put(EXCEPTION_METADATA_KEY, t.getClass().getName());
            logger.error("Error processing item request", t);
            responseObserver.onError(status.asException(metadata));
          }
        }
      }

      @Override
      public void onError(Throwable t) {
        terminated.set(true);
        Status clientStatus = Status.fromThrowable(t);
        if (clientStatus.getCode() == Status.Code.CANCELLED) {
          logger.debug("ProcessItems stream cancelled by client", t);
        } else {
          logger.warn("ProcessItems client stream error: {}", clientStatus, t);
        }
      }

      @Override
      public void onCompleted() {
        if (terminated.compareAndSet(false, true)) {
          responseObserver.onCompleted();
        }
      }
    };
  }

  private static ItemResponse buildErrorResponse(String correlationId, int code, String message) {
    return ItemResponse.newBuilder()
        .setCorrelationId(correlationId)
        .setErrors(
            ItemResponse.Errors.newBuilder()
                .addError(ItemResponse.Error.newBuilder().setCode(code).setMessage(message).build())
                .build())
        .build();
  }

  private List<ValidationResult> validateRequest(ItemRequest itemRequest) {
    return switch (itemRequest.getOperationCase()) {
      case PUT_ITEM ->
          combine(
              TableNameValidator.isValid(itemRequest.getPutItem().getTable()),
              validateSingleKey(itemRequest.getPutItem().getItem().getKey()),
              validateCondition(itemRequest.getPutItem()),
              validateStruct(itemRequest.getPutItem().getItem().getAttributes()),
              itemRequest.getPutItem().hasConditionParams()
                  ? validateStruct(itemRequest.getPutItem().getConditionParams())
                  : List.of());
      case UPDATE_ITEM ->
          combine(
              TableNameValidator.isValid(itemRequest.getUpdateItem().getTable()),
              validateSingleKey(itemRequest.getUpdateItem().getItem().getKey()),
              validateCondition(itemRequest.getUpdateItem()),
              validateStruct(itemRequest.getUpdateItem().getItem().getAttributes()),
              itemRequest.getUpdateItem().hasConditionParams()
                  ? validateStruct(itemRequest.getUpdateItem().getConditionParams())
                  : List.of(),
              validateRemoveAttributes(itemRequest.getUpdateItem()));
      case GET_ITEM ->
          combine(
              TableNameValidator.isValid(itemRequest.getGetItem().getTable()),
              validateSingleKey(itemRequest.getGetItem().getKey()));
      case DELETE_ITEM ->
          combine(
              TableNameValidator.isValid(itemRequest.getDeleteItem().getTable()),
              validateSingleKey(itemRequest.getDeleteItem().getKey()),
              validateCondition(itemRequest.getDeleteItem()),
              itemRequest.getDeleteItem().hasConditionParams()
                  ? validateStruct(itemRequest.getDeleteItem().getConditionParams())
                  : List.of());
      case QUERY ->
          combine(
              TableNameValidator.isValid(itemRequest.getQuery().getTable()),
              validateQueryKeys(itemRequest.getQuery()),
              validateQueryLimit(itemRequest.getQuery()));
      case DELETE_BY_PARTITION ->
          combine(
              TableNameValidator.isValid(itemRequest.getDeleteByPartition().getTable()),
              KeyValidator.isPartitionKeyValid(
                  itemRequest.getDeleteByPartition().getPartitionKey()));
      case BATCH_GET_ITEMS -> validateBatchGetItems(itemRequest.getBatchGetItems());
      case BATCH_WRITE_ITEMS -> validateBatchWriteItems(itemRequest.getBatchWriteItems());
      case TRANSACT_WRITE_ITEMS -> validateTransaction(itemRequest.getTransactWriteItems());
      default -> List.of(new ValidationResult(false, "Operation not set"));
    };
  }

  private static List<ValidationResult> validateRemoveAttributes(
      ItemRequest.UpdateItem updateItem) {
    List<String> removals = updateItem.getRemoveAttributesList();
    if (removals.isEmpty()) {
      return List.of();
    }
    var fields = updateItem.getItem().getAttributes().getFieldsMap();
    List<ValidationResult> errors = List.of();
    for (String attr : removals) {
      if (attr.isEmpty()) {
        errors =
            appendErrors(
                errors,
                List.of(
                    new ValidationResult(
                        false, "Attribute name in remove_attributes cannot be empty")));
      } else if (fields.containsKey(attr)) {
        errors =
            appendErrors(
                errors,
                List.of(
                    new ValidationResult(
                        false,
                        "Cannot update and remove the same attribute in one UpdateItem: " + attr)));
      }
    }
    return errors;
  }

  private List<ValidationResult> validateBatchGetItems(ItemRequest.BatchGetItems batchGetItems) {
    List<ValidationResult> tableErrors = List.of();
    List<ValidationResult> keyErrors = List.of();
    for (ItemRequest.BatchGetItem item : batchGetItems.getItemsList()) {
      tableErrors = appendErrors(tableErrors, TableNameValidator.isValid(item.getTable()));
      keyErrors = appendErrors(keyErrors, validateSingleKey(item.getKey()));
    }
    return combine(tableErrors, keyErrors);
  }

  private List<ValidationResult> validateBatchWriteItems(
      ItemRequest.BatchWriteItems batchWriteItems) {
    List<ValidationResult> operationErrors = List.of();
    List<ValidationResult> tableErrors = List.of();
    List<ValidationResult> keyErrors = List.of();
    List<ValidationResult> valueErrors = List.of();
    for (ItemRequest.BatchWriteItem item : batchWriteItems.getItemsList()) {
      String table;
      com.github.lukaszbudnik.roxdb.v1.Key key;
      List<ValidationResult> itemValueErrors = List.of();
      switch (item.getOperationCase()) {
        case PUT -> {
          table = item.getPut().getTable();
          key = item.getPut().getItem().getKey();
          itemValueErrors = validateStruct(item.getPut().getItem().getAttributes());
        }
        case DELETE -> {
          table = item.getDelete().getTable();
          key = item.getDelete().getKey();
        }
        default -> {
          operationErrors =
              appendErrors(
                  operationErrors,
                  List.of(new ValidationResult(false, "Invalid batch write operation")));
          continue;
        }
      }
      tableErrors = appendErrors(tableErrors, TableNameValidator.isValid(table));
      keyErrors = appendErrors(keyErrors, validateSingleKey(key));
      valueErrors = appendErrors(valueErrors, itemValueErrors);
    }
    return combine(operationErrors, tableErrors, keyErrors, valueErrors);
  }

  private static List<ValidationResult> validateStruct(com.google.protobuf.Struct struct) {
    List<ValidationResult> errors = List.of();
    for (com.google.protobuf.Value value : struct.getFieldsMap().values()) {
      errors = appendErrors(errors, validateValue(value));
    }
    return errors;
  }

  private static List<ValidationResult> validateValue(com.google.protobuf.Value value) {
    return switch (value.getKindCase()) {
      case NUMBER_VALUE, STRING_VALUE, BOOL_VALUE, NULL_VALUE -> List.of();
      case STRUCT_VALUE -> validateStruct(value.getStructValue());
      case LIST_VALUE -> {
        List<ValidationResult> errors = List.of();
        for (com.google.protobuf.Value elem : value.getListValue().getValuesList()) {
          errors = appendErrors(errors, validateValue(elem));
        }
        yield errors;
      }
      default ->
          List.of(new ValidationResult(false, "Unsupported value type: " + value.getKindCase()));
    };
  }

  // combines error groups in order; none of the inputs are modified
  @SafeVarargs
  private static List<ValidationResult> combine(List<ValidationResult>... groups) {
    List<ValidationResult> singleNonEmpty = null;
    List<ValidationResult> combined = null;
    for (List<ValidationResult> group : groups) {
      if (group.isEmpty()) {
        continue;
      }
      if (combined != null) {
        combined.addAll(group);
      } else if (singleNonEmpty != null) {
        combined = new ArrayList<>(singleNonEmpty.size() + group.size());
        combined.addAll(singleNonEmpty);
        combined.addAll(group);
      } else {
        singleNonEmpty = group;
      }
    }
    if (combined != null) {
      return combined;
    }
    return singleNonEmpty != null ? singleNonEmpty : List.of();
  }

  private static List<ValidationResult> validateQueryLimit(ItemRequest.Query query) {
    if (query.getLimit() < 0) {
      return List.of(new ValidationResult(false, "Query limit cannot be negative"));
    }
    return List.of();
  }

  private List<ValidationResult> validateSingleKey(com.github.lukaszbudnik.roxdb.v1.Key key) {
    return KeyValidator.isValid(ProtoUtils.protoToModel(key));
  }

  private List<ValidationResult> validateQueryKeys(ItemRequest.Query query) {
    // When set SortKeyRange must have at least one boundary
    if (query.hasSortKeyRange()
        && !query.getSortKeyRange().hasStart()
        && !query.getSortKeyRange().hasEnd()) {
      return List.of(
          new ValidationResult(false, "When set SortKeyRange must have at least one boundary"));
    }

    String sortKeyStart = null;
    if (query.hasSortKeyRange() && query.getSortKeyRange().hasStart()) {
      sortKeyStart = query.getSortKeyRange().getStart().getValue();
    }
    String sortKeyEnd = null;
    if (query.hasSortKeyRange() && query.getSortKeyRange().hasEnd()) {
      sortKeyEnd = query.getSortKeyRange().getEnd().getValue();
    }

    // query allows empty sort keys so make them non-empty as the default validation will raise
    // errors
    if (sortKeyStart == null) {
      sortKeyStart = " ";
    }
    if (sortKeyEnd == null) {
      sortKeyEnd = " ";
    }

    Key startKey = new Key(query.getPartitionKey(), sortKeyStart);
    Key endKey = new Key(query.getPartitionKey(), sortKeyEnd);

    List<ValidationResult> startKeyValidationResult = KeyValidator.isValid(startKey);
    List<ValidationResult> endKeyValidationResult = KeyValidator.isValid(endKey);

    // create a list of validation results from startKeyValidationResult and endKeyValidationResult
    List<ValidationResult> validationResults = new ArrayList<>(startKeyValidationResult);
    // elements of the endKeyValidationResult are added to the final list
    // only if they are not already present (since the primary key is the same for both we don't
    // want duplicate errors for primary key)
    endKeyValidationResult.stream()
        .filter(vr -> !validationResults.contains(vr))
        .forEach(validationResults::add);

    return validationResults;
  }

  private static List<ValidationResult> validateCondition(ItemRequest.PutItem putItem) {
    return validateCondition(
        putItem.hasConditionExpression(),
        putItem.getConditionExpression(),
        putItem.hasConditionParams());
  }

  private static List<ValidationResult> validateCondition(ItemRequest.UpdateItem updateItem) {
    return validateCondition(
        updateItem.hasConditionExpression(),
        updateItem.getConditionExpression(),
        updateItem.hasConditionParams());
  }

  private static List<ValidationResult> validateCondition(ItemRequest.DeleteItem deleteItem) {
    return validateCondition(
        deleteItem.hasConditionExpression(),
        deleteItem.getConditionExpression(),
        deleteItem.hasConditionParams());
  }

  private static List<ValidationResult> validateCondition(
      boolean hasExpression, String expression, boolean hasParams) {
    Optional<String> expr = hasExpression ? Optional.of(expression) : Optional.empty();
    return ConditionExpressionEvaluator.validate(expr, hasParams);
  }

  // one pass over the items: operation errors, table errors, key errors, then condition errors,
  // each in item order
  private List<ValidationResult> validateTransaction(
      ItemRequest.TransactWriteItems transactWriteItems) {
    List<ValidationResult> operationErrors = List.of();
    List<ValidationResult> tableErrors = List.of();
    List<ValidationResult> keyErrors = List.of();
    List<ValidationResult> conditionErrors = List.of();
    List<ValidationResult> valueErrors = List.of();
    for (ItemRequest.TransactWriteItem item : transactWriteItems.getItemsList()) {
      String table;
      com.github.lukaszbudnik.roxdb.v1.Key key;
      List<ValidationResult> itemConditionErrors;
      List<ValidationResult> itemValueErrors;
      switch (item.getOperationCase()) {
        case PUT -> {
          table = item.getPut().getTable();
          key = item.getPut().getItem().getKey();
          itemConditionErrors = validateCondition(item.getPut());
          itemValueErrors =
              combine(
                  validateStruct(item.getPut().getItem().getAttributes()),
                  item.getPut().hasConditionParams()
                      ? validateStruct(item.getPut().getConditionParams())
                      : List.of());
        }
        case UPDATE -> {
          table = item.getUpdate().getTable();
          key = item.getUpdate().getItem().getKey();
          itemConditionErrors = validateCondition(item.getUpdate());
          itemValueErrors =
              combine(
                  validateStruct(item.getUpdate().getItem().getAttributes()),
                  item.getUpdate().hasConditionParams()
                      ? validateStruct(item.getUpdate().getConditionParams())
                      : List.of(),
                  validateRemoveAttributes(item.getUpdate()));
        }
        case DELETE -> {
          table = item.getDelete().getTable();
          key = item.getDelete().getKey();
          itemConditionErrors = validateCondition(item.getDelete());
          itemValueErrors =
              item.getDelete().hasConditionParams()
                  ? validateStruct(item.getDelete().getConditionParams())
                  : List.of();
        }
        default -> {
          operationErrors =
              appendErrors(
                  operationErrors, List.of(new ValidationResult(false, "Invalid operation")));
          continue;
        }
      }
      tableErrors = appendErrors(tableErrors, TableNameValidator.isValid(table));
      keyErrors = appendErrors(keyErrors, KeyValidator.isValid(ProtoUtils.protoToModel(key)));
      conditionErrors = appendErrors(conditionErrors, itemConditionErrors);
      valueErrors = appendErrors(valueErrors, itemValueErrors);
    }
    return combine(operationErrors, tableErrors, keyErrors, conditionErrors, valueErrors);
  }

  // groups are immutable until their first error; then one buffer per group collects them in order
  private static List<ValidationResult> appendErrors(
      List<ValidationResult> errors, List<ValidationResult> newErrors) {
    if (newErrors.isEmpty()) {
      return errors;
    }
    List<ValidationResult> buffer = errors.isEmpty() ? new ArrayList<>() : errors;
    buffer.addAll(newErrors);
    return buffer;
  }

  private void executeOperation(ItemRequest itemRequest, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    switch (itemRequest.getOperationCase()) {
      case PUT_ITEM -> putItem(itemRequest.getPutItem(), responseBuilder);
      case UPDATE_ITEM -> updateItem(itemRequest.getUpdateItem(), responseBuilder);
      case GET_ITEM -> getItem(itemRequest.getGetItem(), responseBuilder);
      case DELETE_ITEM -> deleteItem(itemRequest.getDeleteItem(), responseBuilder);
      case QUERY -> query(itemRequest.getQuery(), responseBuilder);
      case DELETE_BY_PARTITION ->
          deleteByPartition(itemRequest.getDeleteByPartition(), responseBuilder);
      case BATCH_GET_ITEMS -> batchGetItems(itemRequest.getBatchGetItems(), responseBuilder);
      case BATCH_WRITE_ITEMS -> batchWriteItems(itemRequest.getBatchWriteItems(), responseBuilder);
      case TRANSACT_WRITE_ITEMS ->
          transactWriteItems(itemRequest.getTransactWriteItems(), responseBuilder);
    }
  }

  private void putItem(ItemRequest.PutItem putItem, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    var protoItem = putItem.getItem();
    var tableName = putItem.getTable();
    Map<String, Object> attributes = ProtoUtils.structToMap(protoItem.getAttributes());
    var key = new Key(protoItem.getKey().getPartitionKey(), protoItem.getKey().getSortKey());
    var item = new Item(key, attributes);
    Optional<Condition> condition = ProtoUtils.protoToCondition(putItem);
    if (condition.isPresent()) {
      roxDB.putItem(tableName, item, condition.get());
    } else {
      roxDB.putItem(tableName, item);
    }

    responseBuilder.setPutItemResponse(
        ItemResponse.PutItemResponse.newBuilder().setKey(putItem.getItem().getKey()).build());
  }

  private void updateItem(ItemRequest.UpdateItem updateItem, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    var protoItem = updateItem.getItem();
    var tableName = updateItem.getTable();
    Map<String, Object> attributes = ProtoUtils.structToMap(protoItem.getAttributes());
    var key = new Key(protoItem.getKey().getPartitionKey(), protoItem.getKey().getSortKey());
    var item = new Item(key, attributes);
    List<String> removeAttributes = updateItem.getRemoveAttributesList();
    Optional<Condition> condition = ProtoUtils.protoToCondition(updateItem);
    if (!removeAttributes.isEmpty()) {
      roxDB.updateItem(tableName, item, removeAttributes, condition.orElse(null));
    } else if (condition.isPresent()) {
      roxDB.updateItem(tableName, item, condition.get());
    } else {
      roxDB.updateItem(tableName, item);
    }

    responseBuilder.setUpdateItemResponse(
        ItemResponse.UpdateItemResponse.newBuilder().setKey(updateItem.getItem().getKey()).build());
  }

  private void getItem(ItemRequest.GetItem getItem, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    String tableName = getItem.getTable();
    var key = new Key(getItem.getKey().getPartitionKey(), getItem.getKey().getSortKey());
    var item = roxDB.getItem(tableName, key);
    if (item != null) {
      responseBuilder.setGetItemResponse(
          ItemResponse.GetItemResponse.newBuilder().setItem(ProtoUtils.modelToProto(item)).build());
    } else {
      responseBuilder.setGetItemResponse(
          ItemResponse.GetItemResponse.newBuilder()
              .setItemNotFound(
                  ItemResponse.GetItemResponse.ItemNotFound.newBuilder()
                      .setKey(getItem.getKey())
                      .build())
              .build());
    }
  }

  private void deleteItem(ItemRequest.DeleteItem deleteItem, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    String tableName = deleteItem.getTable();
    var key = new Key(deleteItem.getKey().getPartitionKey(), deleteItem.getKey().getSortKey());
    Optional<Condition> condition = ProtoUtils.protoToCondition(deleteItem);
    if (condition.isPresent()) {
      roxDB.deleteItem(tableName, key, condition.get());
    } else {
      roxDB.deleteItem(tableName, key);
    }

    responseBuilder.setDeleteItemResponse(
        ItemResponse.DeleteItemResponse.newBuilder().setKey(deleteItem.getKey()).build());
  }

  private void query(ItemRequest.Query query, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    String tableName = query.getTable();
    Optional<SortKeyRange> sortKeyRange = Optional.empty();
    if (query.hasSortKeyRange()) {
      SortKeyRange modelSortKeyRange = ProtoUtils.protoToModel(query.getSortKeyRange());
      sortKeyRange = Optional.of(modelSortKeyRange);
    }
    int limit = query.getLimit();
    QueryResult queryResult =
        roxDB.query(tableName, query.getPartitionKey(), limit, sortKeyRange, query.getReverse());
    var itemsQueryResultBuilder = ItemResponse.QueryResponse.ItemsQueryResult.newBuilder();
    for (var item : queryResult.items()) {
      var protoItem = ProtoUtils.modelToProto(item);
      itemsQueryResultBuilder.addItems(protoItem);
    }

    var queryResponseBuilder =
        ItemResponse.QueryResponse.newBuilder()
            .setItemsQueryResult(itemsQueryResultBuilder.build());
    queryResult
        .lastEvaluatedKey()
        .ifPresent(key -> queryResponseBuilder.setLastEvaluatedKey(ProtoUtils.modelToProto(key)));

    responseBuilder.setQueryResponse(queryResponseBuilder.build());
  }

  private void deleteByPartition(
      ItemRequest.DeleteByPartition request, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    roxDB.deleteByPartition(request.getTable(), request.getPartitionKey());
    responseBuilder.setDeleteByPartitionResponse(
        ItemResponse.DeleteByPartitionResponse.newBuilder()
            .setPartitionKey(request.getPartitionKey())
            .build());
  }

  private void batchGetItems(
      ItemRequest.BatchGetItems request, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    List<TableKey> tableKeys =
        request.getItemsList().stream()
            .map(i -> new TableKey(i.getTable(), ProtoUtils.protoToModel(i.getKey())))
            .toList();
    List<BatchGetResult> results = roxDB.batchGetItems(tableKeys);
    var batchRespBuilder = ItemResponse.BatchGetItemsResponse.newBuilder();
    for (BatchGetResult result : results) {
      var itemResultBuilder =
          ItemResponse.BatchGetItemResult.newBuilder().setTable(result.tableName());
      if (result.item() != null) {
        itemResultBuilder.setItem(ProtoUtils.modelToProto(result.item()));
      } else {
        itemResultBuilder.setItemNotFound(
            ItemResponse.GetItemResponse.ItemNotFound.newBuilder()
                .setKey(ProtoUtils.modelToProto(result.key()))
                .build());
      }
      batchRespBuilder.addResults(itemResultBuilder.build());
    }
    responseBuilder.setBatchGetItemsResponse(batchRespBuilder.build());
  }

  private void batchWriteItems(
      ItemRequest.BatchWriteItems request, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    List<BatchWriteOperation> operations =
        request.getItemsList().stream()
            .map(item ->
                switch (item.getOperationCase()) {
                  case PUT ->
                      (BatchWriteOperation)
                          new BatchWriteOperation.Put(
                              item.getPut().getTable(),
                              ProtoUtils.protoToModel(item.getPut().getItem()));
                  case DELETE ->
                      new BatchWriteOperation.Delete(
                          item.getDelete().getTable(),
                          ProtoUtils.protoToModel(item.getDelete().getKey()));
                  default ->
                      throw new IllegalStateException(
                          "Unexpected batch write operation: " + item.getOperationCase());
                })
            .toList();
    List<Key> modifiedKeys = roxDB.batchWriteItems(operations);
    var batchRespBuilder = ItemResponse.BatchWriteItemsResponse.newBuilder();
    for (Key key : modifiedKeys) {
      batchRespBuilder.addModifiedKeys(ProtoUtils.modelToProto(key));
    }
    responseBuilder.setBatchWriteItemsResponse(batchRespBuilder.build());
  }

  private void transactWriteItems(
      ItemRequest.TransactWriteItems transactWriteItems, ItemResponse.Builder responseBuilder)
      throws RocksDBException {
    List<com.github.lukaszbudnik.roxdb.v1.Key> modifiedKeys = new ArrayList<>();

    roxDB.executeTransaction(txCtx -> {
      for (ItemRequest.TransactWriteItem transactWriteItem : transactWriteItems.getItemsList()) {
        switch (transactWriteItem.getOperationCase()) {
          case PUT -> {
            var put = transactWriteItem.getPut();
            var modelItem = ProtoUtils.protoToModel(put.getItem());
            Optional<Condition> condition = ProtoUtils.protoToCondition(put);
            if (condition.isPresent()) {
              txCtx.put(put.getTable(), modelItem, condition.get());
            } else {
              txCtx.put(put.getTable(), modelItem);
            }
            modifiedKeys.add(put.getItem().getKey());
          }
          case UPDATE -> {
            var update = transactWriteItem.getUpdate();
            var modelItem = ProtoUtils.protoToModel(update.getItem());
            List<String> removeAttributes = update.getRemoveAttributesList();
            Optional<Condition> condition = ProtoUtils.protoToCondition(update);
            if (!removeAttributes.isEmpty()) {
              txCtx.update(update.getTable(), modelItem, removeAttributes, condition.orElse(null));
            } else if (condition.isPresent()) {
              txCtx.update(update.getTable(), modelItem, condition.get());
            } else {
              txCtx.update(update.getTable(), modelItem);
            }
            modifiedKeys.add(update.getItem().getKey());
          }
          case DELETE -> {
            var delete = transactWriteItem.getDelete();
            var modelKey = ProtoUtils.protoToModel(delete.getKey());
            Optional<Condition> condition = ProtoUtils.protoToCondition(delete);
            if (condition.isPresent()) {
              txCtx.delete(delete.getTable(), modelKey, condition.get());
            } else {
              txCtx.delete(delete.getTable(), modelKey);
            }
            modifiedKeys.add(delete.getKey());
          }
        }
      }
    });

    responseBuilder.setTransactWriteItemsResponse(
        ItemResponse.TransactWriteItemsResponse.newBuilder()
            .setTransactWriteItemsResult(
                ItemResponse.TransactWriteItemsResponse.TransactWriteItemsResult.newBuilder()
                    .addAllModifiedKeys(modifiedKeys)
                    .build())
            .build());
  }
}
