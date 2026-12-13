package com.github.lukaszbudnik.roxdb.rocksdb;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class TableNameValidatorTest {

  private static final String PATTERN_MESSAGE =
      "Table name must be 3-255 characters and contain only letters, digits, '_', '.', and '-'";
  private static final String RESERVED_MESSAGE = "Table name \"default\" is reserved";

  @ParameterizedTest
  @ValueSource(strings = {"abc", "a.b", "a_b", "a-b", "users", "table1", "A0_", ".-9", "default1"})
  void validNames(String tableName) {
    // when
    List<ValidationResult> results = TableNameValidator.isValid(tableName);

    // then
    assertTrue(results.isEmpty());
  }

  @Test
  void maxLengthNameIsValid() {
    // when
    List<ValidationResult> results = TableNameValidator.isValid("a".repeat(255));

    // then
    assertTrue(results.isEmpty());
  }

  @Test
  void nameLongerThanMaxLengthIsInvalid() {
    // when
    List<ValidationResult> results = TableNameValidator.isValid("a".repeat(256));

    // then
    assertEquals(1, results.size());
    assertFalse(results.get(0).valid());
    assertEquals(PATTERN_MESSAGE, results.get(0).errorMessage());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", "ab", "a b c", "café", "a/b", " abc", "   ", "abc\n", "a\u001Fb"})
  void invalidPatternNames(String tableName) {
    // when
    List<ValidationResult> results = TableNameValidator.isValid(tableName);

    // then
    assertEquals(1, results.size());
    assertFalse(results.get(0).valid());
    assertEquals(PATTERN_MESSAGE, results.get(0).errorMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"default", "Default", "DEFAULT", "dEfAuLt"})
  void reservedNames(String tableName) {
    // when
    List<ValidationResult> results = TableNameValidator.isValid(tableName);

    // then
    assertEquals(1, results.size());
    assertFalse(results.get(0).valid());
    assertEquals(RESERVED_MESSAGE, results.get(0).errorMessage());
  }
}
