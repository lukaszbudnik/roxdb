package com.github.lukaszbudnik.roxdb.rocksdb;

import java.util.List;
import java.util.regex.Pattern;

public class TableNameValidator {
  private static final String RESERVED_NAME = "default";
  private static final Pattern VALID_NAME = Pattern.compile("^[a-zA-Z0-9_.-]{3,255}$");

  public static List<ValidationResult> isValid(String tableName) {
    if (RESERVED_NAME.equalsIgnoreCase(tableName)) {
      return List.of(
          new ValidationResult(false, "Table name \"" + RESERVED_NAME + "\" is reserved"));
    }
    if (tableName == null || !VALID_NAME.matcher(tableName).matches()) {
      return List.of(
          new ValidationResult(
              false,
              "Table name must be 3-255 characters and contain only letters, digits, '_', '.', and"
                  + " '-'"));
    }
    return List.of();
  }
}
