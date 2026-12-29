package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.EvaluationException;
import com.ezylang.evalex.Expression;
import com.ezylang.evalex.config.ExpressionConfiguration;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.functions.FunctionIfc;
import com.ezylang.evalex.operators.OperatorIfc;
import com.ezylang.evalex.parser.ASTNode;
import com.ezylang.evalex.parser.ParseException;
import com.ezylang.evalex.parser.Token;
import com.ezylang.evalex.parser.Token.TokenType;
import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import com.github.lukaszbudnik.roxdb.rocksdb.ValidationResult;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/** Validates and evaluates DynamoDB-style condition expressions using a sandboxed EvalEx config. */
public final class ConditionExpressionEvaluator {
  public static final int MAX_EXPRESSION_LENGTH = 4096;
  static final int MAX_RECURSION_DEPTH = 64;
  private static final int AST_CACHE_MAX_SIZE = 256;

  private static final Map<String, EvaluationValue> CONSTANTS = buildConstants();
  private static final ExpressionConfiguration CONFIGURATION = buildConfiguration();
  private static final Map<String, ASTNode> VALID_AST_CACHE =
      new LinkedHashMap<>(AST_CACHE_MAX_SIZE, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, ASTNode> eldest) {
          return size() > AST_CACHE_MAX_SIZE;
        }
      };

  private ConditionExpressionEvaluator() {}

  private static Map<String, EvaluationValue> buildConstants() {
    Map<String, EvaluationValue> constants = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    constants.put("TRUE", EvaluationValue.TRUE);
    constants.put("FALSE", EvaluationValue.FALSE);
    constants.put("NULL", EvaluationValue.NULL_VALUE);
    return constants;
  }

  private static ExpressionConfiguration buildConfiguration() {
    return ExpressionConfiguration.builder()
        .operatorDictionary(ConditionOperators.dictionary())
        .functionDictionary(ConditionFunctions.dictionary())
        .dataAccessorSupplier(ItemEvaluationDataAccessor::new)
        .defaultConstants(CONSTANTS)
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
    if (getCachedAst(expr) != null) {
      return List.of();
    }

    List<ValidationResult> errors = new ArrayList<>();
    ASTNode root = parseAndValidate(expr, errors);
    if (errors.isEmpty() && root != null) {
      cacheAst(expr, root);
    }
    return errors;
  }

  public static boolean evaluate(Condition condition, Item existingItem) {
    Objects.requireNonNull(condition, "Condition cannot be null");
    ASTNode root = getValidatedAst(condition.expression());
    ItemEvaluationDataAccessor accessor =
        new ItemEvaluationDataAccessor(existingItem, condition.parameters(), CONFIGURATION);

    try {
      EvaluationValue result = evaluateNode(root, accessor, 0);
      return ConditionValues.isTruthy(result);
    } catch (EvaluationException | NumberFormatException | ArithmeticException e) {
      return false;
    }
  }

  private static ASTNode getValidatedAst(String expr) {
    ASTNode cached = getCachedAst(expr);
    if (cached != null) {
      return cached;
    }
    List<ValidationResult> errors = new ArrayList<>();
    ASTNode root = parseAndValidate(expr, errors);
    if (!errors.isEmpty() || root == null) {
      throw new IllegalArgumentException(errors.get(0).errorMessage());
    }
    cacheAst(expr, root);
    return root;
  }

  private static ASTNode getCachedAst(String expr) {
    synchronized (VALID_AST_CACHE) {
      return VALID_AST_CACHE.get(expr);
    }
  }

  private static void cacheAst(String expr, ASTNode ast) {
    synchronized (VALID_AST_CACHE) {
      VALID_AST_CACHE.put(expr, ast);
    }
  }

  private static ASTNode parseAndValidate(String expr, List<ValidationResult> errors) {
    if (expr.isBlank()) {
      errors.add(new ValidationResult(false, "Condition expression cannot be empty"));
      return null;
    }
    if (expr.length() > MAX_EXPRESSION_LENGTH) {
      errors.add(
          new ValidationResult(
              false,
              "Condition expression exceeds maximum length of "
                  + MAX_EXPRESSION_LENGTH
                  + " characters"));
      return null;
    }

    ASTNode root;
    try {
      root = new Expression(expr, CONFIGURATION).getAbstractSyntaxTree();
    } catch (ParseException e) {
      errors.add(new ValidationResult(false, "Invalid condition expression: " + e.getMessage()));
      return null;
    }

    if (isStaticallyNonBooleanRoot(root)) {
      errors.add(
          new ValidationResult(
              false, "Invalid condition expression: expression must evaluate to a boolean"));
      return null;
    }

    validateAstNode(root, 0, errors);
    return errors.isEmpty() ? root : null;
  }

  private static boolean isStaticallyNonBooleanRoot(ASTNode root) {
    Token token = root.getToken();
    return switch (token.getType()) {
      case NUMBER_LITERAL, STRING_LITERAL -> true;
      case VARIABLE_OR_CONSTANT -> "null".equalsIgnoreCase(token.getValue());
      case PREFIX_OPERATOR, INFIX_OPERATOR ->
          "+".equals(token.getValue()) || "-".equals(token.getValue());
      case FUNCTION -> "size".equalsIgnoreCase(token.getValue());
      default -> false;
    };
  }

  private static void validateAstNode(ASTNode node, int depth, List<ValidationResult> errors) {
    if (depth > MAX_RECURSION_DEPTH) {
      errors.add(
          new ValidationResult(
              false,
              "Invalid condition expression: expression exceeds maximum nesting depth of "
                  + MAX_RECURSION_DEPTH));
      return;
    }

    Token token = node.getToken();
    if (token.getType() == TokenType.NUMBER_LITERAL) {
      try {
        EvaluationValue.numberOfString(token.getValue(), CONFIGURATION.getMathContext());
      } catch (NumberFormatException | ArithmeticException e) {
        errors.add(
            new ValidationResult(
                false,
                "Invalid condition expression: invalid numeric literal '"
                    + token.getValue()
                    + "'"));
      }
    } else if (token.getType() == TokenType.FUNCTION) {
      String fnName = token.getValue();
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
      validateAstNode(child, depth + 1, errors);
    }
  }

  private static boolean isItemAttributePath(ASTNode node) {
    return switch (node.getToken().getType()) {
      case VARIABLE_OR_CONSTANT -> {
        String name = node.getToken().getValue();
        yield !"true".equalsIgnoreCase(name)
            && !"false".equalsIgnoreCase(name)
            && !"null".equalsIgnoreCase(name)
            && !ItemEvaluationDataAccessor.PARAMS_VARIABLE.equals(name);
      }
      case STRUCTURE_SEPARATOR, ARRAY_INDEX ->
          !node.getParameters().isEmpty() && isItemAttributePath(node.getParameters().get(0));
      case FUNCTION -> "attr".equalsIgnoreCase(node.getToken().getValue());
      default -> false;
    };
  }

  private static EvaluationValue evaluateNode(
      ASTNode node, ItemEvaluationDataAccessor accessor, int depth) throws EvaluationException {
    if (depth > MAX_RECURSION_DEPTH) {
      throw new EvaluationException(node.getToken(), "Max recursion depth exceeded");
    }

    Token token = node.getToken();
    return switch (token.getType()) {
      case NUMBER_LITERAL ->
          EvaluationValue.numberOfString(token.getValue(), CONFIGURATION.getMathContext());
      case STRING_LITERAL -> EvaluationValue.stringValue(token.getValue());
      case VARIABLE_OR_CONSTANT -> {
        EvaluationValue constant = CONSTANTS.get(token.getValue());
        if (constant != null) {
          yield constant;
        }
        EvaluationValue data = accessor.getData(token.getValue());
        yield data != null ? data : EvaluationValue.UNDEFINED;
      }
      case PREFIX_OPERATOR -> {
        EvaluationValue operand = evaluateNode(node.getParameters().get(0), accessor, depth + 1);
        yield token.getOperatorDefinition().evaluate(null, token, operand);
      }
      case INFIX_OPERATOR -> evaluateInfix(node, token, accessor, depth);
      case ARRAY_INDEX -> evaluateSafeArrayIndex(node, accessor, depth);
      case STRUCTURE_SEPARATOR -> evaluateSafeStructureAccess(node, accessor, depth);
      case FUNCTION -> evaluateFunction(node, token, accessor, depth);
      default -> EvaluationValue.UNDEFINED;
    };
  }

  private static EvaluationValue evaluateInfix(
      ASTNode node, Token token, ItemEvaluationDataAccessor accessor, int depth)
      throws EvaluationException {
    OperatorIfc op = token.getOperatorDefinition();
    ASTNode leftNode = node.getParameters().get(0);
    ASTNode rightNode = node.getParameters().get(1);
    if (op instanceof ConditionOperators.LazyBooleanOperator lazyOp) {
      return lazyOp.evaluateLazy(
          leftNode, rightNode, child -> evaluateUnchecked(child, accessor, depth + 1));
    }
    EvaluationValue left = evaluateNode(leftNode, accessor, depth + 1);
    EvaluationValue right = evaluateNode(rightNode, accessor, depth + 1);
    return op.evaluate(null, token, left, right);
  }

  private static EvaluationValue evaluateSafeArrayIndex(
      ASTNode node, ItemEvaluationDataAccessor accessor, int depth) throws EvaluationException {
    EvaluationValue array = evaluateNode(node.getParameters().get(0), accessor, depth + 1);
    EvaluationValue indexValue = evaluateNode(node.getParameters().get(1), accessor, depth + 1);
    if (!array.isArrayValue() || !indexValue.isNumberValue()) {
      return EvaluationValue.UNDEFINED;
    }
    BigDecimal rawIndex = indexValue.getNumberValue();
    if (rawIndex.signum() < 0) {
      return EvaluationValue.UNDEFINED;
    }
    int idx;
    try {
      idx = rawIndex.intValueExact();
    } catch (ArithmeticException e) {
      return EvaluationValue.UNDEFINED;
    }
    List<EvaluationValue> elements = array.getArrayValue();
    if (idx >= elements.size()) {
      return EvaluationValue.UNDEFINED;
    }
    return elements.get(idx);
  }

  private static EvaluationValue evaluateSafeStructureAccess(
      ASTNode node, ItemEvaluationDataAccessor accessor, int depth) throws EvaluationException {
    EvaluationValue structure = evaluateNode(node.getParameters().get(0), accessor, depth + 1);
    if (!structure.isStructureValue()) {
      return EvaluationValue.UNDEFINED;
    }
    String fieldName = node.getParameters().get(1).getToken().getValue();
    return structure.getStructureValue().getOrDefault(fieldName, EvaluationValue.UNDEFINED);
  }

  private static EvaluationValue evaluateFunction(
      ASTNode node, Token token, ItemEvaluationDataAccessor accessor, int depth)
      throws EvaluationException {
    FunctionIfc fn = token.getFunctionDefinition();
    if (fn instanceof ConditionFunctions.LazyPathFunction lazyFn) {
      return lazyFn.evaluatePath(
          node.getParameters().get(0),
          accessor,
          child -> evaluateUnchecked(child, accessor, depth + 1));
    }
    List<ASTNode> argNodes = node.getParameters();
    EvaluationValue[] argValues = new EvaluationValue[argNodes.size()];
    for (int i = 0; i < argNodes.size(); i++) {
      argValues[i] = evaluateNode(argNodes.get(i), accessor, depth + 1);
    }
    if (fn instanceof ConditionFunctions.ContextFunction ctxFn) {
      return ctxFn.evaluateWithContext(accessor, argValues);
    }
    return fn.evaluate(null, token, argValues);
  }

  private static EvaluationValue evaluateUnchecked(
      ASTNode node, ItemEvaluationDataAccessor accessor, int depth) {
    try {
      return evaluateNode(node, accessor, depth);
    } catch (EvaluationException | NumberFormatException | ArithmeticException e) {
      return EvaluationValue.UNDEFINED;
    }
  }
}
