package com.github.lukaszbudnik.roxdb.condition;

import static org.junit.jupiter.api.Assertions.*;

import com.github.lukaszbudnik.roxdb.rocksdb.Item;
import com.github.lukaszbudnik.roxdb.rocksdb.Key;
import com.github.lukaszbudnik.roxdb.rocksdb.ValidationResult;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConditionExpressionEvaluatorTest {

  private static Item itemWith(Map<String, Object> attrs) {
    return new Item(new Key("pk1", "sk1"), attrs);
  }

  @Test
  void conditionRecordHandlesNullParametersAndDefensivelyCopies() {
    Map<String, Object> mutable = new HashMap<>();
    mutable.put("expected", "OPEN");
    mutable.put("deletedAt", null);
    Condition condition = Condition.of("status = params.expected", mutable);
    mutable.put("expected", "CHANGED");

    assertEquals("OPEN", condition.parameters().get("expected"));
    assertTrue(condition.parameters().containsKey("deletedAt"));
    assertNull(condition.parameters().get("deletedAt"));
    assertEquals(Map.of(), Condition.of("item_exists()", null).parameters());
    assertThrows(NullPointerException.class, () -> Condition.of(null));
  }

  @Test
  void conditionCheckFailedExceptionExposesDetails() {
    Key key = new Key("user#1", "profile");
    ConditionCheckFailedException ex =
        new ConditionCheckFailedException("users", key, "item_not_exists()");

    assertEquals("users", ex.tableName());
    assertEquals(key, ex.key());
    assertEquals("item_not_exists()", ex.conditionExpression());
    assertTrue(ex.getMessage().contains("users"));
    assertTrue(ex.getMessage().contains("user#1"));
    assertTrue(ex.getMessage().contains("profile"));
    assertTrue(ex.getMessage().contains("item_not_exists()"));
  }

  @Test
  void itemExistenceAndNullVsMissingSemantics() {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("status", "OPEN");
    attrs.put("deletedAt", null);
    Item item = itemWith(attrs);

    // Non-existent item
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("item_not_exists()"), null));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("item_exists()"), null));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("attribute_exists(status)"), null));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("attribute_not_exists(status)"), null));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("owner == updatedBy"), null));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("owner != updatedBy"), null));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt == null"), null));

    // Existing item with explicit null vs missing attribute
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("item_exists()"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("item_not_exists()"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("attribute_exists(deletedAt)"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_not_exists(deletedAt)"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt == null"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt != null"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing == null"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("missing != null"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing == missing"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing != missing"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status != 'LOCKED'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("missing != 'LOCKED'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("status != 'OPEN'"), item));
  }

  @Test
  void comparisonLogicalArithmeticOperatorsAndPrecedence() {
    Item item =
        itemWith(
            Map.of(
                "status", "OPEN", "retries", 3, "score", 4.5, "active", true, "label", "beta", "e",
                10, "pi", 20));

    // Equality & numeric type normalization (int vs double)
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries = 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries == 3.0"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status <> 'CLOSED'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status != 'CLOSED'"), item));

    // Ordering
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries < 4"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries <= 3"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries > 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries >= 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("label > 'alpha'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("active > false"), item));

    // Mismatched types never coerce or throw
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries == '3'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries < '4'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("active < 2"), item));

    // Logical AND / OR / NOT / ! precedence
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("NOT status = 'LOCKED' AND retries < 5"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("not status = 'CLOSED' and retries = 3"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status = 'LOCKED' OR (active && retries >= 3)"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("!false && status = 'OPEN'"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("false && missing.deep.field = 1"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("true || missing.deep.field = 1"), item));

    // Unary and infix +/- arithmetic
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries + 2 == 5"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries - 1 == 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("+retries == 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("-retries == -3"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("status + 1 == 1"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("-status == 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("+status == 0"), item));

    // Attributes named e / pi are NOT shadowed by math constants
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("e == 10 && pi == 20"), item));
  }

  @Test
  void caseSensitivityForTopLevelAndNestedAttributes() {
    Item item = itemWith(Map.of("status", "lower", "Status", "UPPER"));

    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status == 'lower'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("Status == 'UPPER'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("STATUS == 'lower'"), item));
  }

  @Test
  void nestedMapsListsEqualityAndSafeTraversal() {
    Map<String, Object> address = Map.of("city", "Wejherowo", "zip", "84-200");
    Map<String, Object> itemMap = new HashMap<>();
    itemMap.put("profile", Map.of("address", address));
    itemMap.put("orders", List.of(Map.of("amount", 10.0), Map.of("amount", 25.0)));
    itemMap.put("tags", Arrays.asList("gold", "vip"));
    itemMap.put("scalar", "text");
    itemMap.put("nullObj", null);
    Item item = itemWith(itemMap);

    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("profile.address.city == 'Wejherowo'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(profile.address.zip)"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(profile.address.country)"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_not_exists(nullObj.city)"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_not_exists(scalar.city)"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("orders[0].amount == 10"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("orders[5].amount == 10"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_not_exists(orders[5].amount)"), item));

    // Structural equality for maps and lists via condition_params
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of(
                "profile.address == params.expectedAddr && tags == params.expectedTags",
                Map.of(
                    "expectedAddr", Map.of("city", "Wejherowo", "zip", "84-200"),
                    "expectedTags", List.of("gold", "vip"))),
            item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of(
                "profile.address == params.other",
                Map.of("other", Map.of("city", "Gdansk", "zip", "84-200"))),
            item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("tags == params.other", Map.of("other", List.of("gold"))), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of(
                "profile.address == params.other", Map.of("other", Map.of("city", "Wejherowo"))),
            item));
  }

  @Test
  void functionsBeginsWithContainsSizeAndAttr() {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("email", "user@example.com");
    attrs.put("roles", List.of("admin", "editor"));
    attrs.put("meta", Map.of("a", 1, "b", 2));
    attrs.put("count", 42);
    attrs.put("custom-key", Map.of("and", "reserved-value", "empty-leaf", "ok"));
    Map<String, Object> nestedNull = new HashMap<>();
    nestedNull.put("leaf", null);
    attrs.put("with-null", nestedNull);
    Item item = itemWith(attrs);

    // begins_with
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("begins_with(email, 'user@')"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("begins_with(email, 'admin@')"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("begins_with(count, '4')"), item));

    // contains (string and list)
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("contains(email, 'example')"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("contains(email, 'other')"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("contains(roles, 'admin')"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("contains(roles, 'guest')"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("contains(count, 4)"), item));

    // size
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("size(roles) == 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("size(meta) == 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("size(email) == 16"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("size(count) == 2"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("size(missing) == 0"), item));

    // attr(...) for hyphenated keys, reserved keywords, and explicit null leaf
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attr('custom-key', 'and') == 'reserved-value'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(attr('with-null', 'leaf'))"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attr('with-null', 'leaf') == null"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_not_exists(attr('with-null', 'absent'))"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(attr('custom-key', 'and', 'deeper'))"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(attr('missing'))"), null));
  }

  @Test
  void conditionParamsSupportNullValues() {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("deletedAt", null);
    Map<String, Object> params = new HashMap<>();
    params.put("expected", null);

    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("deletedAt == params.expected", params), itemWith(attrs)));
  }

  @Test
  void validationAcceptsAbsentExpressionWithoutParams() {
    assertTrue(ConditionExpressionEvaluator.validate(Optional.empty(), false).isEmpty());
  }

  @Test
  void validationRejectsParamsWithoutExpressionAndOversizedExpressions() {
    List<ValidationResult> orphanParams =
        ConditionExpressionEvaluator.validate(Optional.empty(), true);
    assertEquals(1, orphanParams.size());
    assertFalse(orphanParams.get(0).valid());
    assertEquals(
        "Condition parameters require a condition expression", orphanParams.get(0).errorMessage());

    String tooLong = "a".repeat(ConditionExpressionEvaluator.MAX_EXPRESSION_LENGTH + 1);
    List<ValidationResult> lengthErrors =
        ConditionExpressionEvaluator.validate(Optional.of(tooLong), false);
    assertEquals(1, lengthErrors.size());
    assertTrue(lengthErrors.get(0).errorMessage().contains("maximum length"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "   ",
        "status ==",
        "(status == 'OPEN'",
        "42",
        "'hello'",
        "RANDOM() > 0",
        "STR_MATCHES(status, '.*')",
        "2 ^ 100 > 0",
        "attribute_exists('literal')",
        "attribute_exists(123)",
        "attribute_exists(true)",
        "attribute_exists(null)",
        "attribute_exists(params)",
        "attribute_exists(params.expected)",
        "attribute_not_exists(params.expected)",
        "attr()",
        "attr(123)",
        "attr('')"
      })
  void validationRejectsInvalidAndUnsafeExpressions(String expr) {
    List<ValidationResult> errors = ConditionExpressionEvaluator.validate(Optional.of(expr), false);
    assertFalse(errors.isEmpty(), () -> "Expected validation failure for: " + expr);
    assertThrows(
        IllegalArgumentException.class,
        () -> ConditionExpressionEvaluator.evaluate(Condition.of(expr), itemWith(Map.of())));
  }
}
