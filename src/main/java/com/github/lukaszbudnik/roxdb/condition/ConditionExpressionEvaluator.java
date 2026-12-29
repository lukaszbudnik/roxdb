package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.EvaluationException;
import com.ezylang.evalex.Expression;
import com.ezylang.evalex.config.ExpressionConfiguration;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.parser.ASTNode;
import com.ezylang.evalex.parser.ParseException;
import com.ezylang.evalex.parser.Token.TokenType;
import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import com.github.lukaszbudnik.roxdb.rocksdb.ValidationResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/** Validates and evaluates DynamoDB-style condition expressions using a sandboxed EvalEx config. */
public final class ConditionExpressionEvaluator {
  public static final int MAX_EXPRESSION_LENGTH = 4096;
  private static final int MAX_RECURSION_DEPTH = 64;
  private static final String PARAMS_VARIABLE = "params";

  private static final ExpressionConfiguration CONFIGURATION = buildConfiguration();

  private ConditionExpressionEvaluator() {}

  private static ExpressionConfiguration buildConfiguration() {
    Map<String, EvaluationValue> constants = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    constants.put("TRUE", EvaluationValue.TRUE);
    constants.put("FALSE", EvaluationValue.FALSE);
    constants.put("NULL", EvaluationValue.NULL_VALUE);

    return ExpressionConfiguration.builder()
        .operatorDictionary(ConditionOperators.dictionary())
        .functionDictionary(ConditionFunctions.dictionary())
        .dataAccessorSupplier(ItemEvaluationDataAccessor::new)
        .defaultConstants(constants)
        .allowOverwriteConstants(false)
        .singleQuoteStringLiteralsAllowed(true)
        .implicitMultiplicationAllowed(false)
        .arraysAllowed(true)
        .structuresAllowed(true)
        .lenientMode(true)
        .maxRecursionDepth(MAX_RECURSION_DEPTH)
        .build();
  }

  public static List<ValidationResult> validate(
      Optional<String> conditionExpression, boolean hasConditionParams) {
    if (conditionExpression.isEmpty()) {
      if (hasConditionParams) {
        return List.of(
            new ValidationResult(false, "Condition parameters require a condition expression"));
      }
      return List.of();
    }

    String expr = conditionExpression.get();
    if (expr.isBlank()) {
      return List.of(new ValidationResult(false, "Condition expression cannot be empty"));
    }
    if (expr.length() > MAX_EXPRESSION_LENGTH) {
      return List.of(
          new ValidationResult(
              false,
              "Condition expression exceeds maximum length of "
                  + MAX_EXPRESSION_LENGTH
                  + " characters"));
    }

    ASTNode root;
    try {
      root = new Expression(expr, CONFIGURATION).getAbstractSyntaxTree();
    } catch (ParseException e) {
      return List.of(
          new ValidationResult(false, "Invalid condition expression: " + e.getMessage()));
    }

    TokenType rootType = root.getToken().getType();
    if (rootType == TokenType.NUMBER_LITERAL || rootType == TokenType.STRING_LITERAL) {
      return List.of(
          new ValidationResult(
              false, "Invalid condition expression: expression must evaluate to a boolean"));
    }

    List<ValidationResult> errors = new ArrayList<>();
    validateAstNode(root, errors);
    return errors;
  }

  public static boolean evaluate(Condition condition, Item existingItem) {
    Objects.requireNonNull(condition, "Condition cannot be null");
    List<ValidationResult> validationErrors = validate(Optional.of(condition.expression()), false);
    if (!validationErrors.isEmpty()) {
      throw new IllegalArgumentException(validationErrors.get(0).errorMessage());
    }

    ItemEvaluationDataAccessor accessor = new ItemEvaluationDataAccessor(existingItem);
    if (existingItem != null) {
      for (Map.Entry<String, Object> entry : existingItem.attributes().entrySet()) {
        accessor.setData(entry.getKey(), EvaluationValue.of(entry.getValue(), CONFIGURATION));
      }
    }

    if (!condition.parameters().isEmpty()) {
      accessor.setData(PARAMS_VARIABLE, EvaluationValue.of(condition.parameters(), CONFIGURATION));
    } else if (existingItem == null || !existingItem.attributes().containsKey(PARAMS_VARIABLE)) {
      accessor.setData(PARAMS_VARIABLE, EvaluationValue.structureValue(Map.of()));
    }

    try {
      Expression parsed = new Expression(condition.expression(), CONFIGURATION);
      EvaluationValue result = parsed.copy(accessor).evaluate();
      return ConditionValues.isTruthy(result);
    } catch (EvaluationException | ParseException e) {
      return false;
    }
  }

  private static void validateAstNode(ASTNode node, List<ValidationResult> errors) {
    if (node.getToken().getType() == TokenType.FUNCTION) {
      String fnName = node.getToken().getValue();
      if ("attribute_exists".equalsIgnoreCase(fnName)
          || "attribute_not_exists".equalsIgnoreCase(fnName)) {
        if (node.getParameters().size() != 1 || !isItemAttributePath(node.getParameters().get(0))) {
          errors.add(
              new ValidationResult(
                  false,
                  "Invalid condition expression: " + fnName + " requires an item attribute path"));
        }
      } else if ("attr".equalsIgnoreCase(fnName)) {
        if (node.getParameters().isEmpty()) {
          errors.add(
              new ValidationResult(
                  false,
                  "Invalid condition expression: attr requires at least one string segment"));
        } else {
          for (ASTNode segment : node.getParameters()) {
            if (segment.getToken().getType() != TokenType.STRING_LITERAL
                || segment.getToken().getValue().isEmpty()) {
              errors.add(
                  new ValidationResult(
                      false,
                      "Invalid condition expression: attr segments must be non-empty string"
                          + " literals"));
            }
          }
        }
      }
    }

    for (ASTNode child : node.getParameters()) {
      validateAstNode(child, errors);
    }
  }

  private static boolean isItemAttributePath(ASTNode node) {
    return switch (node.getToken().getType()) {
      case VARIABLE_OR_CONSTANT -> {
        String name = node.getToken().getValue();
        yield !"true".equalsIgnoreCase(name)
            && !"false".equalsIgnoreCase(name)
            && !"null".equalsIgnoreCase(name)
            && !PARAMS_VARIABLE.equals(name);
      }
      case STRUCTURE_SEPARATOR, ARRAY_INDEX ->
          !node.getParameters().isEmpty() && isItemAttributePath(node.getParameters().get(0));
      case FUNCTION -> "attr".equalsIgnoreCase(node.getToken().getValue());
      default -> false;
    };
  }
}
