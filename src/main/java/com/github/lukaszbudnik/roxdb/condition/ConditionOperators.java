package com.github.lukaszbudnik.roxdb.condition;

import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_ADDITIVE;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_AND;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_COMPARISON;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_EQUALITY;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_OR;
import static com.ezylang.evalex.operators.OperatorIfc.OPERATOR_PRECEDENCE_UNARY;

import com.ezylang.evalex.EvaluationException;
import com.ezylang.evalex.Expression;
import com.ezylang.evalex.config.MapBasedOperatorDictionary;
import com.ezylang.evalex.config.OperatorDictionaryIfc;
import com.ezylang.evalex.data.EvaluationValue;
import com.ezylang.evalex.operators.AbstractOperator;
import com.ezylang.evalex.operators.InfixOperator;
import com.ezylang.evalex.operators.PrefixOperator;
import com.ezylang.evalex.parser.Token;
import java.math.MathContext;
import java.util.Map;
import java.util.OptionalInt;

/** Deterministic, type-safe operator dictionary for condition expressions. */
final class ConditionOperators {
  // Between AND (4) and equality (7) so `NOT status = 'LOCKED'` parses as `NOT (status = 'LOCKED')`
  private static final int OPERATOR_PRECEDENCE_NOT_KEYWORD = 5;

  private ConditionOperators() {}

  @SuppressWarnings("unchecked")
  static OperatorDictionaryIfc dictionary() {
    return MapBasedOperatorDictionary.ofOperators(
        Map.entry("+", new SafePrefixPlusOperator()),
        Map.entry("-", new SafePrefixMinusOperator()),
        Map.entry("+", new SafeInfixPlusOperator()),
        Map.entry("-", new SafeInfixMinusOperator()),
        Map.entry("=", new EqualsOperator()),
        Map.entry("==", new EqualsOperator()),
        Map.entry("!=", new NotEqualsOperator()),
        Map.entry("<>", new NotEqualsOperator()),
        Map.entry("<", new LessOperator()),
        Map.entry("<=", new LessOrEqualOperator()),
        Map.entry(">", new GreaterOperator()),
        Map.entry(">=", new GreaterOrEqualOperator()),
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
  private static final class LessOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      OptionalInt cmp = ConditionValues.compare(operands[0], operands[1]);
      return EvaluationValue.booleanValue(cmp.isPresent() && cmp.getAsInt() < 0);
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_COMPARISON)
  private static final class LessOrEqualOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      OptionalInt cmp = ConditionValues.compare(operands[0], operands[1]);
      return EvaluationValue.booleanValue(cmp.isPresent() && cmp.getAsInt() <= 0);
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_COMPARISON)
  private static final class GreaterOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      OptionalInt cmp = ConditionValues.compare(operands[0], operands[1]);
      return EvaluationValue.booleanValue(cmp.isPresent() && cmp.getAsInt() > 0);
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_COMPARISON)
  private static final class GreaterOrEqualOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      OptionalInt cmp = ConditionValues.compare(operands[0], operands[1]);
      return EvaluationValue.booleanValue(cmp.isPresent() && cmp.getAsInt() >= 0);
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_AND, operandsLazy = true)
  private static final class LogicalAndOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands)
        throws EvaluationException {
      boolean left =
          ConditionValues.isTruthy(expression.evaluateSubtree(operands[0].getExpressionNode()));
      if (!left) {
        return EvaluationValue.FALSE;
      }
      return EvaluationValue.booleanValue(
          ConditionValues.isTruthy(expression.evaluateSubtree(operands[1].getExpressionNode())));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_OR, operandsLazy = true)
  private static final class LogicalOrOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands)
        throws EvaluationException {
      boolean left =
          ConditionValues.isTruthy(expression.evaluateSubtree(operands[0].getExpressionNode()));
      if (left) {
        return EvaluationValue.TRUE;
      }
      return EvaluationValue.booleanValue(
          ConditionValues.isTruthy(expression.evaluateSubtree(operands[1].getExpressionNode())));
    }
  }

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_UNARY)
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

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_UNARY)
  private static final class SafePrefixPlusOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      return operands[0].isNumberValue() ? operands[0] : EvaluationValue.UNDEFINED;
    }
  }

  @PrefixOperator(precedence = OPERATOR_PRECEDENCE_UNARY)
  private static final class SafePrefixMinusOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      if (!operands[0].isNumberValue()) {
        return EvaluationValue.UNDEFINED;
      }
      MathContext mc = expression.getConfiguration().getMathContext();
      return EvaluationValue.numberValue(operands[0].getNumberValue().negate(mc));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_ADDITIVE)
  private static final class SafeInfixPlusOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      if (!operands[0].isNumberValue() || !operands[1].isNumberValue()) {
        return EvaluationValue.UNDEFINED;
      }
      MathContext mc = expression.getConfiguration().getMathContext();
      return EvaluationValue.numberValue(
          operands[0].getNumberValue().add(operands[1].getNumberValue(), mc));
    }
  }

  @InfixOperator(precedence = OPERATOR_PRECEDENCE_ADDITIVE)
  private static final class SafeInfixMinusOperator extends AbstractOperator {
    @Override
    public EvaluationValue evaluate(
        Expression expression, Token operatorToken, EvaluationValue... operands) {
      if (!operands[0].isNumberValue() || !operands[1].isNumberValue()) {
        return EvaluationValue.UNDEFINED;
      }
      MathContext mc = expression.getConfiguration().getMathContext();
      return EvaluationValue.numberValue(
          operands[0].getNumberValue().subtract(operands[1].getNumberValue(), mc));
    }
  }
}
