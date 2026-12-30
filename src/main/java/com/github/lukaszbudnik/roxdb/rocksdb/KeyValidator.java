package com.github.lukaszbudnik.roxdb.rocksdb;

import static com.github.lukaszbudnik.roxdb.rocksdb.RoxDBImpl.PARTITION_SORT_KEY_SEPARATOR;

import java.util.ArrayList;
import java.util.List;

public class KeyValidator {
  public static List<ValidationResult> isPartitionKeyValid(String partitionKey) {
    List<ValidationResult> validationResults = new ArrayList<>();
    if (partitionKey == null || partitionKey.isEmpty()) {
      validationResults.add(new ValidationResult(false, "Partition key cannot be blank"));
    } else if (partitionKey.contains(String.valueOf(PARTITION_SORT_KEY_SEPARATOR))) {
      validationResults.add(
          new ValidationResult(
              false,
              String.format(
                  "Partition key cannot contain character U+%04X",
                  (int) PARTITION_SORT_KEY_SEPARATOR)));
    }
    return validationResults;
  }

  public static List<ValidationResult> isValid(Key key) {
    List<ValidationResult> validationResults =
        new ArrayList<>(isPartitionKeyValid(key.partitionKey()));
    if (key.sortKey().isEmpty()) {
      validationResults.add(new ValidationResult(false, "Sort key cannot be blank"));
    }
    if (key.sortKey().contains(String.valueOf(PARTITION_SORT_KEY_SEPARATOR))) {
      validationResults.add(
          new ValidationResult(
              false,
              String.format(
                  "Sort key cannot contain character U+%04X", (int) PARTITION_SORT_KEY_SEPARATOR)));
    }
    return validationResults;
  }
}
