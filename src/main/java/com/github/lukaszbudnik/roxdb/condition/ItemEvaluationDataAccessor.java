package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.data.DataAccessorIfc;
import com.ezylang.evalex.data.EvaluationValue;
import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import java.util.HashMap;
import java.util.Map;

/** Case-sensitive data accessor exposing the current RocksDB item state and bound parameters. */
class ItemEvaluationDataAccessor implements DataAccessorIfc {
  private final Map<String, EvaluationValue> variables = new HashMap<>();
  private final boolean itemExists;
  private final Map<String, Object> rawAttributes;

  ItemEvaluationDataAccessor() {
    this(false, Map.of());
  }

  ItemEvaluationDataAccessor(Item existingItem) {
    this(existingItem != null, existingItem == null ? Map.of() : existingItem.attributes());
  }

  private ItemEvaluationDataAccessor(boolean itemExists, Map<String, Object> rawAttributes) {
    this.itemExists = itemExists;
    this.rawAttributes = rawAttributes;
  }

  boolean itemExists() {
    return itemExists;
  }

  Map<String, Object> rawAttributes() {
    return rawAttributes;
  }

  @Override
  public EvaluationValue getData(String variable) {
    return variables.get(variable);
  }

  @Override
  public void setData(String variable, EvaluationValue value) {
    variables.put(variable, value);
  }
}
