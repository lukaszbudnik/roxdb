package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.data.EvaluationValue.DataType;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;

/** Strict, null-safe comparison helpers for condition expressions. */
final class ConditionValues {
  private ConditionValues() {}

  static boolean isTruthy(EvaluationValue value) {
    return value != null && value.isBooleanValue() && Boolean.TRUE.equals(value.getBooleanValue());
  }

  static boolean isUndefined(EvaluationValue value) {
    return value == null || value.getDataType() == DataType.UNDEFINED;
  }

  static boolean areEqual(EvaluationValue left, EvaluationValue right) {
    if (isUndefined(left) || isUndefined(right)) {
      return false;
    }
    if (left.getDataType() == DataType.NULL && right.getDataType() == DataType.NULL) {
      return true;
    }
    if (left.getDataType() != right.getDataType()) {
      return false;
    }
    return switch (left.getDataType()) {
      case NUMBER -> left.getNumberValue().compareTo(right.getNumberValue()) == 0;
      case STRING -> Objects.equals(left.getStringValue(), right.getStringValue());
      case BOOLEAN -> Objects.equals(left.getBooleanValue(), right.getBooleanValue());
      case ARRAY -> listsEqual(left.getArrayValue(), right.getArrayValue());
      case STRUCTURE -> mapsEqual(left.getStructureValue(), right.getStructureValue());
      default -> false;
    };
  }

  static OptionalInt compare(EvaluationValue left, EvaluationValue right) {
    if (isUndefined(left) || isUndefined(right)) {
      return OptionalInt.empty();
    }
    if (left.getDataType() == DataType.NULL || right.getDataType() == DataType.NULL) {
      return OptionalInt.empty();
    }
    if (left.getDataType() != right.getDataType()) {
      return OptionalInt.empty();
    }
    return switch (left.getDataType()) {
      case NUMBER -> OptionalInt.of(left.getNumberValue().compareTo(right.getNumberValue()));
      case STRING -> OptionalInt.of(left.getStringValue().compareTo(right.getStringValue()));
      case BOOLEAN -> OptionalInt.of(left.getBooleanValue().compareTo(right.getBooleanValue()));
      default -> OptionalInt.empty();
    };
  }

  private static boolean listsEqual(List<EvaluationValue> left, List<EvaluationValue> right) {
    if (left.size() != right.size()) {
      return false;
    }
    for (int i = 0; i < left.size(); i++) {
      if (!areEqual(left.get(i), right.get(i))) {
        return false;
      }
    }
    return true;
  }

  private static boolean mapsEqual(
      Map<String, EvaluationValue> left, Map<String, EvaluationValue> right) {
    if (left.size() != right.size()) {
      return false;
    }
    for (Map.Entry<String, EvaluationValue> entry : left.entrySet()) {
      if (!right.containsKey(entry.getKey())) {
        return false;
      }
      if (!areEqual(entry.getValue(), right.get(entry.getKey()))) {
        return false;
      }
    }
    return true;
  }
}
