package com.github.lukaszbudnik.roxdb.condition;

import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_ADDITIVE;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_AND;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_COMPARISON;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_EQUALITY;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_OR;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_UNARY;

import com.ezylang.evalex.Expression;
import com.ezylang.evalex.config.ExpressionConfiguration;
import com.ezylang.evalex.config.MapBasedOperatorDictionary;
import com.ezylang.evalex.config.OperatorDictionaryIfc;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.operators.AbstractOperator;
import com.ezylang.evalex.operators.InfixOperator;
import com.ezylang.evalex.operators.PrefixOperator;
import com.ezylang.evalex.parser.ASTNode;
import com.ezylang.evalex.parser.Token;
import java.math.BigDecimal;
import java.math.MathContext;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Function;
import java.util.function.IntPredicate;

/** Deterministic, type-safe operator dictionary for condition expressions. */
final class ConditionOperators {
  // Between AND (4) and equality (7) so `NOT status = 'LOCKED'` parses as `NOT (status = 'LOCKED')`
  private static final int OPERATOR_PRECEDENCE_NOT_KEYWORD = 5;

  @FunctionalInterface
  interface DecimalBiOp {
    BigDecimal apply(BigDecimal left, BigDecimal right, MathContext mc);
  }

  interface LazyBooleanOperator {
    EvaluationValue evaluateLazy(
        ASTNode leftNode, ASTNode rightNode, Function<ASTNode, EvaluationValue> evaluator);
  }

  private ConditionOperators() {}

  @SuppressWarnings("unchecked")
  static OperatorDictionaryIfc dictionary() {
    return MapBasedOperatorDictionary.ofOperators(
        Map.entry("+", new SafePrefixPlusOperator()),
        Map.entry("-", new SafePrefixMinusOperator()),
        Map.entry("+", new SafeAdditiveOperator(BigDecimal::add)),
        Map.entry("-", new SafeAdditiveOperator(BigDecimal::subtract)),
        Map.entry("=", new EqualsOperator()),
        Map.entry("==", new EqualsOperator()),
        Map.entry("!=", new NotEqualsOperator()),
        Map.entry("<>", new NotEqualsOperator()),
        Map.entry("<", new RelationalOperator(cmp -> cmp < 0)),
        Map.entry("<=", new RelationalOperator(cmp -> cmp <= 0)),
        Map.entry(">", new RelationalOperator(cmp -> cmp > 0)),
        Map.entry(">=", new RelationalOperator(cmp -> cmp >= 0)),
        Map.entry("&&", new LogicalAndOperator()),
        Map.entry("AND", new LogicalAndOperator()),
        Map.entry("||", new LogicalOrOperator()),
        Map.entry("OR", new LogicalOrOperator()),
        Map.entry("!", new UnaryNotOperator()),
        Map.entry("NOT", new KeywordNotOperator()));
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_EQUALITY)
  private static final class EqualsOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return EvaluationValue.booleanValue(ConditionValues.areEqual(operands[0], operands[1]));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_EQUALITY)
  private static final class NotEqualsOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      if (ConditionValues.isUndefined(operands[0]) && ConditionValues.isUndefined(operands[1])) {
        return EvaluationValue.FALSE;
      }
      return EvaluationValue.booleanValue(!ConditionValues.areEqual(operands[0], operands[1]));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_COMPARISON)
  private static final class RelationalOperator extends AbstractOperator {
    private final IntPredicate comparisonPredicate;

    private RelationalOperator(IntPredicate comparisonPredicate) {
      this.comparisonPredicate = comparisonPredicate;
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      OptionalInt cmp = ConditionValues.compare(operands[0], operands[1]);
      return EvaluationValue.booleanValue(
          cmp.isPresent() && comparisonPredicate.test(cmp.getAsInt()));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_AND, operandsLazy = true)
  private static final class LogicalAndOperator extends AbstractOperator
      implements LazyBooleanOperator {
    @Override
    public EvaluationValue evaluateLazy(
        ASTNode leftNode, ASTNode rightNode, Function<ASTNode, EvaluationValue> evaluator) {
      if (!ConditionValues.isTruthy(evaluator.apply(leftNode))) {
        return EvaluationValue.FALSE;
      }
      return EvaluationValue.booleanValue(ConditionValues.isTruthy(evaluator.apply(rightNode)));
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return EvaluationValue.booleanValue(
          ConditionValues.isTruthy(operands[0]) && ConditionValues.isTruthy(operands[1]));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_OR, operandsLazy = true)
  private static final class LogicalOrOperator extends AbstractOperator
      implements LazyBooleanOperator {
    @Override
    public EvaluationValue evaluateLazy(
        ASTNode leftNode, ASTNode rightNode, Function<ASTNode, EvaluationValue> evaluator) {
      if (ConditionValues.isTruthy(evaluator.apply(leftNode))) {
        return EvaluationValue.TRUE;
      }
      return EvaluationValue.booleanValue(ConditionValues.isTruthy(evaluator.apply(rightNode)));
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return EvaluationValue.booleanValue(
          ConditionValues.isTruthy(operands[0]) || ConditionValues.isTruthy(operands[1]));
    }
  }

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_UNARY, leftAssociative = false)
  private static final class UnaryNotOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return EvaluationValue.booleanValue(!ConditionValues.isTruthy(operands[0]));
    }
  }

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_NOT_KEYWORD, leftAssociative = false)
  private static final class KeywordNotOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return EvaluationValue.booleanValue(!ConditionValues.isTruthy(operands[0]));
    }
  }

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_UNARY, leftAssociative = false)
  private static final class SafePrefixPlusOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return operands[0].isNumberValue() ? operands[0] : EvaluationValue.UNDEFINED;
    }
  }

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_UNARY, leftAssociative = false)
  private static final class SafePrefixMinusOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      if (!operands[0].isNumberValue()) {
        return EvaluationValue.UNDEFINED;
      }
      try {
        return EvaluationValue.numberValue(
            operands[0].getNumberValue().negate(ExpressionConfiguration.DEFAULT_MATH_CONTEXT));
      } catch (ArithmeticException e) {
        return EvaluationValue.UNDEFINED;
      }
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_ADDITIVE)
  private static final class SafeAdditiveOperator extends AbstractOperator {
    private final DecimalBiOp operation;

    private SafeAdditiveOperator(DecimalBiOp operation) {
      this.operation = operation;
    }

    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      if (!operands[0].isNumberValue() || !operands[1].isNumberValue()) {
        return EvaluationValue.UNDEFINED;
      }
      try {
        return EvaluationValue.numberValue(
            operation.apply(
                operands[0].getNumberValue(),
                operands[1].getNumberValue(),
                ExpressionConfiguration.DEFAULT_MATH_CONTEXT));
      } catch (ArithmeticException e) {
        return EvaluationValue.UNDEFINED;
      }
    }
  }
}
