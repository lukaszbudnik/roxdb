package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.EvaluationException;
import com.ezylang.evalex.config.ExpressionConfiguration;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.functions.FunctionIfc;
import com.ezylang.evalex.operators.OperatorIfc;
import com.ezylang.evalex.parser.ASTNode;
import com.ezylang.evalex.parser.ParseException;
import com.ezylang.evalex.parser.ShuntingYardConverter;
import com.ezylang.evalex.parser.Token;
import com.ezylang.evalex.parser.Token.TokenType;
import com.ezylang.evalex.parser.Tokenizer;
import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import com.github.lukaszbudnik.roxdb.rocksdb.ValidationResult;
import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/** Validates and evaluates DynamoDB-style condition expressions using a sandboxed EvalEx parser. */
public final class ConditionExpressionEvaluator {
  public static final int MAX_EXPRESSION_LENGTH = 4096;
  static final int MAX_RECURSION_DEPTH = 64;
  private static final int AST_CACHE_MAX_SIZE = 256;

  private static final Object UNDEFINED_SENTINEL = new Object();
  private static final Object NOT_RAW_PATH = new Object();

  private enum NestingFrame {
    GROUP_PAREN,
    FUNC_PAREN,
    ARRAY
  }

  /** Pre-validated, immutable compiled condition expression for zero-reparse execution. */
  public static final class CompiledExpression {
    private final ASTNode root;
    private final IdentityHashMap<Token, EvaluationValue> parsedNumbers;
    private final boolean needsItemAttributes;

    private CompiledExpression(
        ASTNode root,
        IdentityHashMap<Token, EvaluationValue> parsedNumbers,
        boolean needsItemAttributes) {
      this.root = root;
      this.parsedNumbers = parsedNumbers;
      this.needsItemAttributes = needsItemAttributes;
    }

    /** Returns {@code true} if evaluating this expression reads any stored item attributes. */
    public boolean needsItemAttributes() {
      return needsItemAttributes;
    }

    /** Evaluates this compiled expression against the supplied parameters and item state. */
    public boolean evaluate(Map<String, Object> parameters, Item existingItem) {
      return ConditionExpressionEvaluator.evaluateCompiled(this, parameters, existingItem);
    }
  }

  private static final Map<String, EvaluationValue> CONSTANTS = buildConstants();
  private static final ExpressionConfiguration PARSER_CONFIG = buildParserConfiguration();
  private static final ConcurrentHashMap<String, CompiledExpression> VALID_AST_CACHE =
      new ConcurrentHashMap<>();
  private static final ConcurrentLinkedQueue<String> CACHE_ORDER = new ConcurrentLinkedQueue<>();

  private ConditionExpressionEvaluator() {}

  private static Map<String, EvaluationValue> buildConstants() {
    Map<String, EvaluationValue> constants = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    constants.put("TRUE", EvaluationValue.TRUE);
    constants.put("FALSE", EvaluationValue.FALSE);
    constants.put("NULL", EvaluationValue.NULL_VALUE);
    return constants;
  }

  private static ExpressionConfiguration buildParserConfiguration() {
    return ExpressionConfiguration.builder()
        .operatorDictionary(ConditionOperators.dictionary())
        .functionDictionary(ConditionFunctions.dictionary())
        .singleQuoteStringLiteralsAllowed(true)
        .implicitMultiplicationAllowed(false)
        .arraysAllowed(true)
        .structuresAllowed(true)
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
    if (VALID_AST_CACHE.containsKey(expr)) {
      return List.of();
    }

    List<ValidationResult> errors = new ArrayList<>();
    CompiledExpression compiled = parseAndValidate(expr, errors);
    if (errors.isEmpty() && compiled != null) {
      cacheCompiled(expr, compiled);
    }
    return errors;
  }

  public static CompiledExpression compile(Condition condition) {
    Objects.requireNonNull(condition, "Condition cannot be null");
    return getCompiled(condition.expression());
  }

  public static boolean evaluate(Condition condition, Item existingItem) {
    CompiledExpression compiled = compile(condition);
    return evaluateCompiled(compiled, condition.parameters(), existingItem);
  }

  private static boolean evaluateCompiled(
      CompiledExpression compiled, Map<String, Object> parameters, Item existingItem) {
    ItemEvaluationDataAccessor accessor = new ItemEvaluationDataAccessor(existingItem, parameters);
    try {
      EvaluationValue result = evaluateNode(compiled.root, compiled, accessor, 0);
      return ConditionValues.isTruthy(result);
    } catch (EvaluationException | NumberFormatException | ArithmeticException e) {
      return false;
    }
  }

  private static CompiledExpression getCompiled(String expr) {
    CompiledExpression cached = VALID_AST_CACHE.get(expr);
    if (cached != null) {
      return cached;
    }
    List<ValidationResult> errors = new ArrayList<>();
    CompiledExpression compiled = parseAndValidate(expr, errors);
    if (!errors.isEmpty() || compiled == null) {
      throw new IllegalArgumentException(errors.get(0).errorMessage());
    }
    cacheCompiled(expr, compiled);
    return compiled;
  }

  private static void cacheCompiled(String expr, CompiledExpression compiled) {
    if (VALID_AST_CACHE.putIfAbsent(expr, compiled) == null) {
      CACHE_ORDER.offer(expr);
      while (VALID_AST_CACHE.size() > AST_CACHE_MAX_SIZE) {
        String oldest = CACHE_ORDER.poll();
        if (oldest == null) {
          break;
        }
        VALID_AST_CACHE.remove(oldest);
      }
    }
  }

  private static CompiledExpression parseAndValidate(String expr, List<ValidationResult> errors) {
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

    List<Token> tokens;
    try {
      tokens = new Tokenizer(expr, PARSER_CONFIG).parse();
    } catch (ParseException e) {
      errors.add(new ValidationResult(false, "Invalid condition expression: " + e.getMessage()));
      return null;
    }

    String tokenError = validateTokenStructure(tokens);
    if (tokenError != null) {
      errors.add(new ValidationResult(false, "Invalid condition expression: " + tokenError));
      return null;
    }

    ASTNode root;
    try {
      root = new ShuntingYardConverter(expr, tokens, PARSER_CONFIG).toAbstractSyntaxTree();
    } catch (ParseException e) {
      errors.add(new ValidationResult(false, "Invalid condition expression: " + e.getMessage()));
      return null;
    } catch (NoSuchElementException e) {
      errors.add(new ValidationResult(false, "Invalid condition expression: malformed syntax"));
      return null;
    }

    if (isStaticallyNonBooleanRoot(root)) {
      errors.add(
          new ValidationResult(
              false, "Invalid condition expression: expression must evaluate to a boolean"));
      return null;
    }

    IdentityHashMap<Token, EvaluationValue> parsedNumbers = new IdentityHashMap<>();
    boolean[] depthExceededReported = {false};
    boolean[] needsItemAttributes = {false};
    validateAstNode(root, 0, errors, parsedNumbers, depthExceededReported, needsItemAttributes);
    return errors.isEmpty()
        ? new CompiledExpression(root, parsedNumbers, needsItemAttributes[0])
        : null;
  }

  /**
   * Strict 2-state operand-vs-operator token validator. Enforces valid delimiter pairing, rejects
   * adjacent operands, leading infix operators, malformed `.` accessors, and unparenthesized
   * keyword {@code NOT} following higher-precedence operators before passing tokens to EvalEx's
   * {@link ShuntingYardConverter}.
   */
  private static String validateTokenStructure(List<Token> tokens) {
    if (tokens.isEmpty()) {
      return "expression cannot be empty";
    }
    Deque<NestingFrame> frames = new ArrayDeque<>();
    boolean expectingOperand = true;
    boolean expectFieldName = false;
    boolean expectFuncParen = false;
    Token previous = null;

    for (Token current : tokens) {
      TokenType type = current.getType();

      if (expectFieldName) {
        if (type != TokenType.VARIABLE_OR_CONSTANT) {
          return "expected attribute name after '.'";
        }
        expectFieldName = false;
        expectingOperand = false;
        previous = current;
        continue;
      }

      if (expectFuncParen) {
        if (type != TokenType.BRACE_OPEN) {
          return "expected '(' after function name";
        }
        frames.push(NestingFrame.FUNC_PAREN);
        expectFuncParen = false;
        expectingOperand = true;
        previous = current;
        continue;
      }

      if (expectingOperand) {
        switch (type) {
          case NUMBER_LITERAL, STRING_LITERAL, VARIABLE_OR_CONSTANT -> expectingOperand = false;
          case FUNCTION -> expectFuncParen = true;
          case PREFIX_OPERATOR -> {
            if ("NOT".equalsIgnoreCase(current.getValue())
                && previous != null
                && (previous.getType() == TokenType.PREFIX_OPERATOR
                    || previous.getType() == TokenType.INFIX_OPERATOR)
                && previous.getOperatorDefinition().getPrecedence()
                    > ConditionOperators.OPERATOR_PRECEDENCE_NOT_KEYWORD) {
              return "'"
                  + current.getValue()
                  + "' after '"
                  + previous.getValue()
                  + "' must be parenthesized";
            }
          }
          case BRACE_OPEN -> frames.push(NestingFrame.GROUP_PAREN);
          case BRACE_CLOSE -> {
            if (!frames.isEmpty()
                && frames.peek() == NestingFrame.FUNC_PAREN
                && previous != null
                && previous.getType() == TokenType.BRACE_OPEN) {
              frames.pop();
              expectingOperand = false;
            } else {
              return "unexpected ')'";
            }
          }
          default -> {
            return "unexpected token '" + current.getValue() + "'";
          }
        }
      } else {
        switch (type) {
          case INFIX_OPERATOR -> expectingOperand = true;
          case STRUCTURE_SEPARATOR -> {
            if (previous == null
                || (previous.getType() != TokenType.VARIABLE_OR_CONSTANT
                    && previous.getType() != TokenType.BRACE_CLOSE
                    && previous.getType() != TokenType.ARRAY_CLOSE)) {
              return "unexpected '.'";
            }
            expectFieldName = true;
          }
          case ARRAY_OPEN -> {
            frames.push(NestingFrame.ARRAY);
            expectingOperand = true;
          }
          case BRACE_CLOSE -> {
            if (frames.isEmpty() || frames.peek() == NestingFrame.ARRAY) {
              return "mismatched parentheses or brackets";
            }
            frames.pop();
          }
          case ARRAY_CLOSE -> {
            if (frames.isEmpty() || frames.peek() != NestingFrame.ARRAY) {
              return "mismatched parentheses or brackets";
            }
            frames.pop();
          }
          case COMMA -> {
            if (frames.isEmpty() || frames.peek() != NestingFrame.FUNC_PAREN) {
              return "unexpected comma outside function arguments";
            }
            expectingOperand = true;
          }
          default -> {
            return "unexpected token '" + current.getValue() + "'";
          }
        }
      }
      previous = current;
    }

    if (expectFieldName) {
      return "expected attribute name after '.'";
    }
    if (expectFuncParen) {
      return "expected '(' after function name";
    }
    if (expectingOperand) {
      return "unexpected end of expression";
    }
    if (!frames.isEmpty()) {
      return "unclosed parenthesis or bracket";
    }
    return null;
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

  private static void validateAstNode(
      ASTNode node,
      int depth,
      List<ValidationResult> errors,
      IdentityHashMap<Token, EvaluationValue> parsedNumbers,
      boolean[] depthExceededReported,
      boolean[] needsItemAttributes) {
    if (depth > MAX_RECURSION_DEPTH) {
      if (!depthExceededReported[0]) {
        depthExceededReported[0] = true;
        errors.add(
            new ValidationResult(
                false,
                "Invalid condition expression: expression exceeds maximum nesting depth of "
                    + MAX_RECURSION_DEPTH));
      }
      return;
    }

    Token token = node.getToken();
    switch (token.getType()) {
      case NUMBER_LITERAL -> {
        try {
          parsedNumbers.put(
              token,
              EvaluationValue.numberOfString(
                  token.getValue(), ExpressionConfiguration.DEFAULT_MATH_CONTEXT));
        } catch (NumberFormatException | ArithmeticException e) {
          errors.add(
              new ValidationResult(
                  false,
                  "Invalid condition expression: invalid numeric literal '"
                      + token.getValue()
                      + "'"));
        }
      }
      case VARIABLE_OR_CONSTANT -> {
        String name = token.getValue();
        if (!CONSTANTS.containsKey(name)
            && !ItemEvaluationDataAccessor.PARAMS_VARIABLE.equals(name)) {
          needsItemAttributes[0] = true;
        }
      }
      case FUNCTION -> {
        String fnName = token.getValue();
        if ("attribute_exists".equalsIgnoreCase(fnName)
            || "attribute_not_exists".equalsIgnoreCase(fnName)) {
          needsItemAttributes[0] = true;
          if (node.getParameters().size() != 1
              || !isItemAttributePath(node.getParameters().get(0))) {
            errors.add(
                new ValidationResult(
                    false,
                    "Invalid condition expression: "
                        + fnName
                        + " requires an item attribute path"));
          }
        } else if ("attr".equalsIgnoreCase(fnName)) {
          needsItemAttributes[0] = true;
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
      default -> {
        // other nodes validated by children traversal
      }
    }

    List<ASTNode> children = node.getParameters();
    int childLimit = token.getType() == TokenType.STRUCTURE_SEPARATOR ? 1 : children.size();
    for (int i = 0; i < childLimit; i++) {
      validateAstNode(
          children.get(i),
          depth + 1,
          errors,
          parsedNumbers,
          depthExceededReported,
          needsItemAttributes);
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
      ASTNode node, CompiledExpression compiled, ItemEvaluationDataAccessor accessor, int depth)
      throws EvaluationException {
    if (depth > MAX_RECURSION_DEPTH) {
      throw new EvaluationException(node.getToken(), "Max recursion depth exceeded");
    }

    Token token = node.getToken();
    return switch (token.getType()) {
      case NUMBER_LITERAL -> {
        EvaluationValue preParsed = compiled.parsedNumbers.get(token);
        yield preParsed != null
            ? preParsed
            : EvaluationValue.numberOfString(
                token.getValue(), ExpressionConfiguration.DEFAULT_MATH_CONTEXT);
      }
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
        EvaluationValue operand =
            evaluateNode(node.getParameters().get(0), compiled, accessor, depth + 1);
        yield token.getOperatorDefinition().evaluate(null, token, operand);
      }
      case INFIX_OPERATOR -> evaluateInfix(node, token, compiled, accessor, depth);
      case ARRAY_INDEX -> evaluateSafeArrayIndex(node, compiled, accessor, depth);
      case STRUCTURE_SEPARATOR -> evaluateSafeStructureAccess(node, compiled, accessor, depth);
      case FUNCTION -> evaluateFunction(node, token, compiled, accessor, depth);
      default -> EvaluationValue.UNDEFINED;
    };
  }

  private static EvaluationValue evaluateInfix(
      ASTNode node,
      Token token,
      CompiledExpression compiled,
      ItemEvaluationDataAccessor accessor,
      int depth)
      throws EvaluationException {
    OperatorIfc op = token.getOperatorDefinition();
    ASTNode leftNode = node.getParameters().get(0);
    ASTNode rightNode = node.getParameters().get(1);
    if (op instanceof ConditionOperators.LazyBooleanOperator lazyOp) {
      return lazyOp.evaluateLazy(
          leftNode, rightNode, child -> evaluateUnchecked(child, compiled, accessor, depth + 1));
    }
    EvaluationValue left = evaluateNode(leftNode, compiled, accessor, depth + 1);
    EvaluationValue right = evaluateNode(rightNode, compiled, accessor, depth + 1);
    return op.evaluate(null, token, left, right);
  }

  /**
   * Walks raw {@link Map}/{@link List} paths rooted at an item attribute or {@code params} so
   * nested lookups only convert the final resolved leaf instead of eagerly converting entire
   * subtrees.
   */
  private static Object resolveRawPath(
      ASTNode node, CompiledExpression compiled, ItemEvaluationDataAccessor accessor, int depth)
      throws EvaluationException {
    if (depth > MAX_RECURSION_DEPTH) {
      throw new EvaluationException(node.getToken(), "Max recursion depth exceeded");
    }
    Token token = node.getToken();
    return switch (token.getType()) {
      case VARIABLE_OR_CONSTANT -> {
        String name = token.getValue();
        if (CONSTANTS.containsKey(name)) {
          yield NOT_RAW_PATH;
        }
        if (ItemEvaluationDataAccessor.PARAMS_VARIABLE.equals(name)) {
          yield accessor.rawParams();
        }
        if (!accessor.itemExists() || !accessor.rawAttributes().containsKey(name)) {
          yield UNDEFINED_SENTINEL;
        }
        yield accessor.rawAttributes().get(name);
      }
      case STRUCTURE_SEPARATOR -> {
        Object parent = resolveRawPath(node.getParameters().get(0), compiled, accessor, depth + 1);
        if (parent == NOT_RAW_PATH) {
          yield NOT_RAW_PATH;
        }
        if (parent == UNDEFINED_SENTINEL || !(parent instanceof Map<?, ?> map)) {
          yield UNDEFINED_SENTINEL;
        }
        String field = node.getParameters().get(1).getToken().getValue();
        yield map.containsKey(field) ? map.get(field) : UNDEFINED_SENTINEL;
      }
      case ARRAY_INDEX -> {
        Object parent = resolveRawPath(node.getParameters().get(0), compiled, accessor, depth + 1);
        if (parent == NOT_RAW_PATH) {
          yield NOT_RAW_PATH;
        }
        if (parent == UNDEFINED_SENTINEL || !(parent instanceof List<?> list)) {
          yield UNDEFINED_SENTINEL;
        }
        EvaluationValue indexValue =
            evaluateNode(node.getParameters().get(1), compiled, accessor, depth + 1);
        int idx = extractListIndex(indexValue, list.size());
        yield idx >= 0 ? list.get(idx) : UNDEFINED_SENTINEL;
      }
      default -> NOT_RAW_PATH;
    };
  }

  private static int extractListIndex(EvaluationValue indexValue, int size) {
    if (!indexValue.isNumberValue()) {
      return -1;
    }
    BigDecimal rawIndex = indexValue.getNumberValue();
    if (rawIndex.signum() < 0) {
      return -1;
    }
    int idx;
    try {
      idx = rawIndex.intValueExact();
    } catch (ArithmeticException e) {
      return -1;
    }
    return idx < size ? idx : -1;
  }

  private static EvaluationValue evaluateSafeArrayIndex(
      ASTNode node, CompiledExpression compiled, ItemEvaluationDataAccessor accessor, int depth)
      throws EvaluationException {
    Object raw = resolveRawPath(node, compiled, accessor, depth);
    if (raw != NOT_RAW_PATH) {
      return raw == UNDEFINED_SENTINEL
          ? EvaluationValue.UNDEFINED
          : ConditionValues.toEvaluationValue(raw);
    }

    EvaluationValue array =
        evaluateNode(node.getParameters().get(0), compiled, accessor, depth + 1);
    EvaluationValue indexValue =
        evaluateNode(node.getParameters().get(1), compiled, accessor, depth + 1);
    if (!array.isArrayValue()) {
      return EvaluationValue.UNDEFINED;
    }
    List<EvaluationValue> elements = array.getArrayValue();
    int idx = extractListIndex(indexValue, elements.size());
    return idx >= 0 ? elements.get(idx) : EvaluationValue.UNDEFINED;
  }

  private static EvaluationValue evaluateSafeStructureAccess(
      ASTNode node, CompiledExpression compiled, ItemEvaluationDataAccessor accessor, int depth)
      throws EvaluationException {
    Object raw = resolveRawPath(node, compiled, accessor, depth);
    if (raw != NOT_RAW_PATH) {
      return raw == UNDEFINED_SENTINEL
          ? EvaluationValue.UNDEFINED
          : ConditionValues.toEvaluationValue(raw);
    }

    EvaluationValue structure =
        evaluateNode(node.getParameters().get(0), compiled, accessor, depth + 1);
    if (!structure.isStructureValue()) {
      return EvaluationValue.UNDEFINED;
    }
    String fieldName = node.getParameters().get(1).getToken().getValue();
    return structure.getStructureValue().getOrDefault(fieldName, EvaluationValue.UNDEFINED);
  }

  private static EvaluationValue evaluateFunction(
      ASTNode node,
      Token token,
      CompiledExpression compiled,
      ItemEvaluationDataAccessor accessor,
      int depth)
      throws EvaluationException {
    FunctionIfc fn = token.getFunctionDefinition();
    if (fn instanceof ConditionFunctions.LazyPathFunction lazyFn) {
      return lazyFn.evaluatePath(
          node.getParameters().get(0),
          accessor,
          child -> evaluateUnchecked(child, compiled, accessor, depth + 1));
    }
    List<ASTNode> argNodes = node.getParameters();
    EvaluationValue[] argValues = new EvaluationValue[argNodes.size()];
    for (int i = 0; i < argNodes.size(); i++) {
      argValues[i] = evaluateNode(argNodes.get(i), compiled, accessor, depth + 1);
    }
    if (fn instanceof ConditionFunctions.ContextFunction ctxFn) {
      return ctxFn.evaluateWithContext(accessor, argValues);
    }
    return fn.evaluate(null, token, argValues);
  }

  private static EvaluationValue evaluateUnchecked(
      ASTNode node, CompiledExpression compiled, ItemEvaluationDataAccessor accessor, int depth) {
    try {
      return evaluateNode(node, compiled, accessor, depth);
    } catch (EvaluationException | NumberFormatException | ArithmeticException e) {
      return EvaluationValue.UNDEFINED;
    }
  }
}
