package com.github.lukaszbudnik.roxdb.condition;

import com.ezylang.evalex.Expression;
import com.ezylang.evalex.config.FunctionDictionaryIfc;
import com.ezylang.evalex.config.MapBasedFunctionDictionary;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.functions.AbstractFunction;
import com.ezylang.evalex.functions.FunctionParameter;
import com.ezylang.evalex.parser.ASTNode;
import com.ezylang.evalex.parser.Token;
import java.math.BigDecimal;
import java.util.Map;
import java.util.function.Function;

/** Sandboxed, deterministic function dictionary for condition expressions. */
final class ConditionFunctions {
  interface LazyPathFunction {
    EvaluationValue evaluatePath(
        ASTNode pathNode,
        ItemEvaluationDataAccessor accessor,
        Function<ASTNode, EvaluationValue> evaluator);
  }

  interface ContextFunction {
    EvaluationValue evaluateWithContext(
        ItemEvaluationDataAccessor accessor, EvaluationValue... parameterValues);
  }

  private ConditionFunctions() {}

  @SuppressWarnings("unchecked")
  static FunctionDictionaryIfc dictionary() {
    return MapBasedFunctionDictionary.ofFunctions(
        Map.entry("ITEM_EXISTS", new ItemExistenceFunction(false)),
        Map.entry("ITEM_NOT_EXISTS", new ItemExistenceFunction(true)),
        Map.entry("ATTRIBUTE_EXISTS", new PathExistenceFunction(false)),
        Map.entry("ATTRIBUTE_NOT_EXISTS", new PathExistenceFunction(true)),
        Map.entry("BEGINS_WITH", new BeginsWithFunction()),
        Map.entry("CONTAINS", new ContainsFunction()),
        Map.entry("SIZE", new SizeFunction()),
        Map.entry("ATTR", new AttrFunction()));
  }

  private static final class ItemExistenceFunction extends AbstractFunction
      implements ContextFunction {
    private final boolean negate;

    private ItemExistenceFunction(boolean negate) {
      this.negate = negate;
    }

    @Override
    public EvaluationValue evaluateWithContext(
        ItemEvaluationDataAccessor accessor, EvaluationValue... parameterValues) {
      return EvaluationValue.booleanValue(negate ? !accessor.itemExists() : accessor.itemExists());
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token functionToken, EvaluationValue... parameterValues) {
      return evaluateWithContext(
          (ItemEvaluationDataAccessor) expression.getDataAccessor(), parameterValues);
    }
  }

  @FunctionParameter(name = "path", isLazy = true)
  private static final class PathExistenceFunction extends AbstractFunction
      implements LazyPathFunction {
    private final boolean negate;

    private PathExistenceFunction(boolean negate) {
      this.negate = negate;
    }

    @Override
    public EvaluationValue evaluatePath(
        ASTNode pathNode,
        ItemEvaluationDataAccessor accessor,
        Function<ASTNode, EvaluationValue> evaluator) {
      boolean exists =
          accessor.itemExists() && !ConditionValues.isUndefined(evaluator.apply(pathNode));
      return EvaluationValue.booleanValue(negate ? !exists : exists);
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token functionToken, EvaluationValue... parameterValues) {
      return EvaluationValue.booleanValue(negate);
    }
  }

  @FunctionParameter(name = "value")
  @FunctionParameter(name = "prefix")
  private static final class BeginsWithFunction extends AbstractFunction {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token functionToken, EvaluationValue... parameterValues) {
      EvaluationValue value = parameterValues[0];
      EvaluationValue prefix = parameterValues[1];
      if (!value.isStringValue() || !prefix.isStringValue()) {
        return EvaluationValue.FALSE;
      }
      return EvaluationValue.booleanValue(
          value.getStringValue().startsWith(prefix.getStringValue()));
    }
  }

  @FunctionParameter(name = "target")
  @FunctionParameter(name = "operand")
  private static final class ContainsFunction extends AbstractFunction {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token functionToken, EvaluationValue... parameterValues) {
      EvaluationValue target = parameterValues[0];
      EvaluationValue operand = parameterValues[1];
      if (target.isStringValue() && operand.isStringValue()) {
        return EvaluationValue.booleanValue(
            target.getStringValue().contains(operand.getStringValue()));
      }
      if (target.isArrayValue() && !ConditionValues.isUndefined(operand)) {
        boolean found =
            target.getArrayValue().stream()
                .anyMatch(element -> ConditionValues.areEqual(element, operand));
        return EvaluationValue.booleanValue(found);
      }
      return EvaluationValue.FALSE;
    }
  }

  @FunctionParameter(name = "value")
  private static final class SizeFunction extends AbstractFunction {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token functionToken, EvaluationValue... parameterValues) {
      EvaluationValue value = parameterValues[0];
      if (value.isStringValue()) {
        return EvaluationValue.numberValue(BigDecimal.valueOf(value.getStringValue().length()));
      }
      if (value.isArrayValue()) {
        return EvaluationValue.numberValue(BigDecimal.valueOf(value.getArrayValue().size()));
      }
      if (value.isStructureValue()) {
        return EvaluationValue.numberValue(BigDecimal.valueOf(value.getStructureValue().size()));
      }
      return EvaluationValue.UNDEFINED;
    }
  }

  @FunctionParameter(name = "segments", isVarArg = true)
  private static final class AttrFunction extends AbstractFunction implements ContextFunction {
    @Override
    public EvaluationValue evaluateWithContext(
        ItemEvaluationDataAccessor accessor, EvaluationValue... parameterValues) {
      if (!accessor.itemExists() || parameterValues.length == 0) {
        return EvaluationValue.UNDEFINED;
      }
      Object current = accessor.rawAttributes();
      for (EvaluationValue segmentValue : parameterValues) {
        if (!segmentValue.isStringValue() || segmentValue.getStringValue().isEmpty()) {
          return EvaluationValue.UNDEFINED;
        }
        if (!(current instanceof Map<?, ?> map)) {
          return EvaluationValue.UNDEFINED;
        }
        String segment = segmentValue.getStringValue();
        if (!map.containsKey(segment)) {
          return EvaluationValue.UNDEFINED;
        }
        current = map.get(segment);
      }
      return ConditionValues.toEvaluationValue(current, accessor.configuration());
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token functionToken, EvaluationValue... parameterValues) {
      return evaluateWithContext(
          (ItemEvaluationDataAccessor) expression.getDataAccessor(), parameterValues);
    }
  }
}
