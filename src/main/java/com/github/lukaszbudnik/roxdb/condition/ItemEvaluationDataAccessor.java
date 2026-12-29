package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.config.ExpressionConfiguration;
import com.ezylang.evalex.data.DataAccessorIfc;
import com.ezylang.evalex.data.EvaluationValue;
import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import java.util.HashMap;
import java.util.Map;

/**
 * Case-sensitive, lazily converting data accessor exposing the current RocksDB item state and
 * unconditionally isolated {@code params} bindings.
 */
class ItemEvaluationDataAccessor implements DataAccessorIfc {
  static final String PARAMS_VARIABLE = "params";

  private final boolean itemExists;
  private final Map<String, Object> rawAttributes;
  private final Map<String, Object> rawParams;
  private final ExpressionConfiguration configuration;
  private final Map<String, EvaluationValue> cache = new HashMap<>();
  private EvaluationValue cachedParams;

  ItemEvaluationDataAccessor() {
    this(null, Map.of(), null);
  }

  ItemEvaluationDataAccessor(
      Item existingItem, Map<String, Object> rawParams, ExpressionConfiguration configuration) {
    this.itemExists = existingItem != null;
    this.rawAttributes = existingItem == null ? Map.of() : existingItem.attributes();
    this.rawParams = rawParams == null ? Map.of() : rawParams;
    this.configuration = configuration;
  }

  boolean itemExists() {
    return itemExists;
  }

  Map<String, Object> rawAttributes() {
    return rawAttributes;
  }

  ExpressionConfiguration configuration() {
    return configuration;
  }

  @Override
  public EvaluationValue getData(String variable) {
    // Always reserve `params` for condition_params so stored item attributes cannot shadow it.
    if (PARAMS_VARIABLE.equals(variable)) {
      if (cachedParams == null) {
        cachedParams =
            rawParams.isEmpty()
                ? EvaluationValue.structureValue(Map.of())
                : ConditionValues.toEvaluationValue(rawParams, configuration);
      }
      return cachedParams;
    }

    if (cache.containsKey(variable)) {
      return cache.get(variable);
    }
    if (!rawAttributes.containsKey(variable)) {
      return null;
    }
    EvaluationValue converted =
        ConditionValues.toEvaluationValue(rawAttributes.get(variable), configuration);
    cache.put(variable, converted);
    return converted;
  }

  @Override
  public void setData(String variable, EvaluationValue value) {
    cache.put(variable, value);
  }
}
