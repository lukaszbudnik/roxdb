package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.config.ExpressionConfiguration;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.data.EvaluationValue.DataType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;

/** Strict, null-safe conversion and comparison helpers for condition expressions. */
final class ConditionValues {
  private ConditionValues() {}

  static boolean isTruthy(EvaluationValue value) {
    return value != null && value.isBooleanValue() && Boolean.TRUE.equals(value.getBooleanValue());
  }

  static boolean isUndefined(EvaluationValue value) {
    return value == null || value.getDataType() == DataType.UNDEFINED;
  }

  /**
   * Safely converts arbitrary Java values (from RocksDB items or Protobuf Struct parameters) into
   * {@link EvaluationValue} without throwing on non-finite floats/doubles, null map keys, or
   * unsupported Java types (including non-standard {@link Number} subclasses).
   */
  static EvaluationValue toEvaluationValue(Object value) {
    if (value == null) {
      return EvaluationValue.NULL_VALUE;
    }
    if (value instanceof String s) {
      return EvaluationValue.stringValue(s);
    }
    if (value instanceof Boolean b) {
      return EvaluationValue.booleanValue(b);
    }
    if (value instanceof BigDecimal bd) {
      return EvaluationValue.numberValue(bd);
    }
    if (value instanceof BigInteger bi) {
      return EvaluationValue.numberValue(
          new BigDecimal(bi, ExpressionConfiguration.DEFAULT_MATH_CONTEXT));
    }
    if (value instanceof Double d) {
      return Double.isFinite(d)
          ? EvaluationValue.numberValue(
              new BigDecimal(Double.toString(d), ExpressionConfiguration.DEFAULT_MATH_CONTEXT))
          : EvaluationValue.UNDEFINED;
    }
    if (value instanceof Float f) {
      return Float.isFinite(f)
          ? EvaluationValue.numberValue(BigDecimal.valueOf(f))
          : EvaluationValue.UNDEFINED;
    }
    if (value instanceof Long l) {
      return EvaluationValue.numberValue(BigDecimal.valueOf(l));
    }
    if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
      return EvaluationValue.numberValue(BigDecimal.valueOf(((Number) value).longValue()));
    }
    if (value instanceof List<?> list) {
      List<EvaluationValue> converted = new ArrayList<>(list.size());
      for (Object elem : list) {
        converted.add(toEvaluationValue(elem));
      }
      return EvaluationValue.arrayValue(converted);
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, EvaluationValue> converted = new HashMap<>(map.size());
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        if (entry.getKey() != null) {
          converted.put(entry.getKey().toString(), toEvaluationValue(entry.getValue()));
        }
      }
      return EvaluationValue.structureValue(converted);
    }
    return EvaluationValue.UNDEFINED;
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
