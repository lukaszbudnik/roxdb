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
    return switch (value) {
      case null -> EvaluationValue.NULL_VALUE;
      case String s -> EvaluationValue.stringValue(s);
      case Boolean b -> EvaluationValue.booleanValue(b);
      case BigDecimal bd -> EvaluationValue.numberValue(bd);
      case BigInteger bi ->
          EvaluationValue.numberValue(
              new BigDecimal(bi, ExpressionConfiguration.DEFAULT_MATH_CONTEXT));
      case Double d ->
          Double.isFinite(d)
              ? EvaluationValue.numberValue(
                  new BigDecimal(Double.toString(d), ExpressionConfiguration.DEFAULT_MATH_CONTEXT))
              : EvaluationValue.UNDEFINED;
      case Float f ->
          Float.isFinite(f)
              ? EvaluationValue.numberValue(
                  new BigDecimal(Float.toString(f), ExpressionConfiguration.DEFAULT_MATH_CONTEXT))
              : EvaluationValue.UNDEFINED;
      case Long l -> EvaluationValue.numberValue(BigDecimal.valueOf(l));
      case Integer i -> EvaluationValue.numberValue(BigDecimal.valueOf(i));
      case Short s -> EvaluationValue.numberValue(BigDecimal.valueOf(s));
      case Byte b -> EvaluationValue.numberValue(BigDecimal.valueOf(b));
      case List<?> list -> {
        List<EvaluationValue> converted = new ArrayList<>(list.size());
        for (Object elem : list) {
          converted.add(toEvaluationValue(elem));
        }
        yield EvaluationValue.arrayValue(converted);
      }
      case Map<?, ?> map -> {
        Map<String, EvaluationValue> converted = HashMap.newHashMap(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
          if (entry.getKey() != null) {
            converted.put(entry.getKey().toString(), toEvaluationValue(entry.getValue()));
          }
        }
        yield EvaluationValue.structureValue(converted);
      }
      default -> EvaluationValue.UNDEFINED;
    };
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
