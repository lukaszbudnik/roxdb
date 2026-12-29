package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.data.EvaluationValue;
import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import java.util.HashMap;
import java.util.Map;

/**
 * Case-sensitive, lazily converting evaluation context exposing the current RocksDB item state and
 * unconditionally isolated {@code params} bindings.
 */
final class ItemEvaluationDataAccessor {
  static final String PARAMS_VARIABLE = "params";

  private final boolean itemExists;
  private final Map<String, Object> rawAttributes;
  private final Map<String, Object> rawParams;
  private final Map<String, EvaluationValue> cache = new HashMap<>();
  private EvaluationValue cachedParams;

  ItemEvaluationDataAccessor(Item existingItem, Map<String, Object> rawParams) {
    this.itemExists = existingItem != null;
    this.rawAttributes = existingItem == null ? Map.of() : existingItem.attributes();
    this.rawParams = rawParams == null ? Map.of() : rawParams;
  }

  boolean itemExists() {
    return itemExists;
  }

  Map<String, Object> rawAttributes() {
    return rawAttributes;
  }

  Map<String, Object> rawParams() {
    return rawParams;
  }

  EvaluationValue getData(String variable) {
    // Always reserve `params` for condition_params so stored item attributes cannot shadow it.
    if (PARAMS_VARIABLE.equals(variable)) {
      if (cachedParams == null) {
        cachedParams =
            rawParams.isEmpty()
                ? EvaluationValue.structureValue(Map.of())
                : ConditionValues.toEvaluationValue(rawParams);
      }
      return cachedParams;
    }

    if (cache.containsKey(variable)) {
      return cache.get(variable);
    }
    if (!rawAttributes.containsKey(variable)) {
      return null;
    }
    EvaluationValue converted = ConditionValues.toEvaluationValue(rawAttributes.get(variable));
    cache.put(variable, converted);
    return converted;
  }
}
