package com.github.lukaszbudnik.roxdb.condition;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public record Condition(String expression, Map<String, Object> parameters) {
  public Condition {
    Objects.requireNonNull(expression, "Condition expression cannot be null");
    parameters =
        (parameters == null || parameters.isEmpty())
            ? Map.of()
            : Collections.unmodifiableMap(new HashMap<>(parameters));
  }

  public static Condition of(String expression) {
    return new Condition(expression, Map.of());
  }

  public static Condition of(String expression, Map<String, Object> parameters) {
    return new Condition(expression, parameters);
  }
}
