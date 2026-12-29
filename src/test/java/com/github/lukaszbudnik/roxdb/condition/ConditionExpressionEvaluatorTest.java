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
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConditionExpressionEvaluatorTest {

  private static Item itemWith(Map<String, Object> attrs) {
    return new Item(new Key("pk1", "sk1"), attrs);
  }

  @Test
  void conditionRecordHandlesNullEmptyAndDefensiveCopy() {
    Map<String, Object> mutable = new HashMap<>();
    mutable.put("expected", "OPEN");
    mutable.put("deletedAt", null);
    Condition condition = Condition.of("status = params.expected", mutable);
    mutable.put("expected", "CHANGED");

    assertEquals("OPEN", condition.parameters().get("expected"));
    assertTrue(condition.parameters().containsKey("deletedAt"));
    assertNull(condition.parameters().get("deletedAt"));
    assertSame(Map.of(), Condition.of("item_exists()", null).parameters());
    assertSame(Map.of(), Condition.of("item_exists()", Map.of()).parameters());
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

    // Ordered comparisons against missing or explicit null attributes return false
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing < 10"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing <= 10"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing > 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("missing >= 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt < 10"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt <= 10"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt > 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("deletedAt >= 0"), item));
  }

  @Test
  void storedItemParamsAttributeCannotShadowEmptyOrOmittedConditionParams() {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("role", "admin");
    attrs.put("params", Map.of("requiredRole", "admin"));
    Item item = itemWith(attrs);

    // Omitted and empty condition_params must bind `params` to empty map, NOT
    // item.attributes.params
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("role == params.requiredRole"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("role == params.requiredRole", Map.of()), item));
    // Explicit bound param succeeds
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("role == params.requiredRole", Map.of("requiredRole", "admin")), item));
    // Stored item attribute named "params" remains reachable explicitly via attr(...)
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attr('params', 'requiredRole') == 'admin'"), item));
  }

  @Test
  void comparisonLogicalArithmeticOperatorsAndPrecedence() {
    Item item =
        itemWith(
            Map.of(
                "status", "OPEN", "retries", 3, "score", 4.5, "active", true, "label", "beta", "e",
                10, "pi", 20));

    // Equality, double-quoted string literals, boolean equality & numeric normalization
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries = 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries == 3.0"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status == \"OPEN\""), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("active == true"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("active == false"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status <> 'CLOSED'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status != 'CLOSED'"), item));

    // Ordering positive, negative, and equality boundaries
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries < 4"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries < 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries <= 3"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries <= 2"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries > 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries > 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries >= 3"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries >= 4"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("label > 'alpha'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("active > false"), item));

    // Mismatched types never coerce or throw
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries == '3'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("retries < '4'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("active < 2"), item));

    // Logical AND / OR / NOT / ! precedence, negative cases, and prefix chaining
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("NOT status = 'LOCKED' AND retries < 5"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("NOT status = 'OPEN'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("not true"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("!true"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("!!active"), item));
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
    // Precedence without parentheses: AND binds tighter than OR
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("true OR false AND false"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("false AND true OR true"), item));
    // Non-boolean dynamic attribute as root evaluates false safely
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("status"), item));

    // Unary and infix +/- arithmetic and prefix chaining
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries + 2 == 5"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("retries - 1 == 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("+retries == 3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("-retries == -3"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("--retries == 3"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("status + 1 == 1"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("status - 1 == 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("-status == 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("+status == 0"), item));

    // BigDecimal exponent overflow in +/- triggers ArithmeticException and returns false safely
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("9e2147483647 + 9e2147483647 == 1"), item));

    // Attributes named e / pi are NOT shadowed by math constants
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("e == 10 && pi == 20"), item));

    // Parenthesized NOT after equality/logical operators evaluates accurately
    Item boolItem = itemWith(Map.of("status", "CLOSED", "flag", false, "otherFlag", false));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status == 'OPEN' AND flag == (NOT otherFlag)"), boolItem));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status == 'OPEN' OR flag == (NOT otherFlag)"), boolItem));
    Item trueBoolItem = itemWith(Map.of("status", "OPEN", "flag", false, "otherFlag", true));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status == 'OPEN' AND flag == (NOT otherFlag)"), trueBoolItem));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status == 'OPEN' OR flag == (NOT otherFlag)"), trueBoolItem));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("NOT status = 'CLOSED' AND NOT flag"), trueBoolItem));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("NOT !otherFlag"), trueBoolItem));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("NOT NOT flag"), trueBoolItem));

    // Float decimal precision preserved (0.1f == 0.1 without double-widening drift)
    Item floatItem =
        itemWith(
            Map.of(
                "f",
                0.1f,
                "l",
                10L,
                "s",
                (short) 2,
                "b",
                (byte) 3,
                "bi",
                java.math.BigInteger.valueOf(4),
                "bd",
                new java.math.BigDecimal("5.25")));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("f == 0.1 && l == 10 && s == 2 && b == 3 && bi == 4 && bd == 5.25"),
            floatItem));
  }

  @Test
  void compiledExpressionTracksItemAttributeNeedAndLazyPathAvoidsSiblingConversion() {
    assertFalse(
        ConditionExpressionEvaluator.compile(Condition.of("item_exists()")).needsItemAttributes());
    assertFalse(
        ConditionExpressionEvaluator.compile(Condition.of("item_not_exists()"))
            .needsItemAttributes());
    assertFalse(
        ConditionExpressionEvaluator.compile(Condition.of("item_exists() && params.ok == true"))
            .needsItemAttributes());
    assertTrue(
        ConditionExpressionEvaluator.compile(Condition.of("status == 'OPEN'"))
            .needsItemAttributes());
    assertTrue(
        ConditionExpressionEvaluator.compile(Condition.of("attribute_exists(status)"))
            .needsItemAttributes());
    assertTrue(
        ConditionExpressionEvaluator.compile(Condition.of("attr('status') == 'OPEN'"))
            .needsItemAttributes());

    // Sibling attribute containing NaN inside the same nested map/params is never touched
    Map<String, Object> nested = new HashMap<>();
    nested.put("city", "Warsaw");
    nested.put("badSibling", Double.NaN);
    nested.put("nullLeaf", null);
    Map<String, Object> params = new HashMap<>();
    params.put("expectedCity", "Warsaw");
    params.put("unusedBad", Double.POSITIVE_INFINITY);
    Item item = itemWith(Map.of("profile", nested));

    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("profile.city == params.expectedCity", params), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("profile.nullLeaf == null"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(profile.nullLeaf)"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attribute_exists(profile.missingLeaf)"), item));
    // Non-raw-path structure access (attr(...).city) still resolves cleanly
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("attr('profile').city == 'Warsaw'"), item));
  }

  @Test
  void caseSensitivityForTopLevelAndNestedAttributes() {
    Item item =
        itemWith(
            Map.of(
                "status", "lower",
                "Status", "UPPER",
                "nested", Map.of("key", "lowerNested", "Key", "upperNested")));

    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status == 'lower'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("Status == 'UPPER'"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("STATUS == 'lower'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("nested.key == 'lowerNested' && nested.Key == 'upperNested'"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("nested.KEY == 'lowerNested'"), item));
  }

  @Test
  void nestedMapsListsCompoundTraversalAndStructuralEquality() {
    Map<String, Object> address = Map.of("city", "Wejherowo", "zip", "84-200");
    Map<String, Object> itemMap = new HashMap<>();
    itemMap.put("status", "OPEN");
    itemMap.put("profile", Map.of("address", address));
    itemMap.put("orders", List.of(Map.of("amount", 10.0), Map.of("amount", 25.0)));
    itemMap.put("emptyOrders", List.of());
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

    // Regression tests: failed array/scalar traversals return UNDEFINED and never abort OR/NOT/!=
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("orders[5].amount == 10 OR status == 'OPEN'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("emptyOrders[0].amount == 10 OR status == 'OPEN'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("orders[-1].amount == 10 OR status == 'OPEN'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of(
                "orders[0].owner == params.worker OR item_not_exists()", Map.of("worker", "a")),
            null));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("missing[0] == 1 OR item_not_exists()"), null));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("scalar.city == 'NYC' OR status == 'OPEN'"), item));
    assertTrue(
        ConditionExpressionEvaluator.evaluate(Condition.of("NOT (orders[5].amount == 10)"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("orders[5].amount != 10"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("scalar.city != 'NYC'"), item));
    // Non-integer and overflowing array indices evaluate to UNDEFINED instead of
    // truncating/wrapping
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("tags[0.9] == 'gold'"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("tags[4294967296] == 'gold'"), item));

    // Structural equality for maps and lists (including equal-size mismatches)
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
            Condition.of(
                "profile.address == params.other",
                Map.of("other", Map.of("city", "Wejherowo", "postal", "84-200"))),
            item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("tags == params.other", Map.of("other", List.of("gold"))), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("tags == params.other", Map.of("other", List.of("gold", "silver"))),
            item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of(
                "profile.address == params.other", Map.of("other", Map.of("city", "Wejherowo"))),
            item));
  }

  @Test
  void nonFiniteDoublesAndUnsupportedJavaValuesNeverThrow() {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("status", "OPEN");
    attrs.put("nanVal", Double.NaN);
    attrs.put("infVal", Double.POSITIVE_INFINITY);
    attrs.put("negInfVal", Double.NEGATIVE_INFINITY);
    attrs.put("floatNan", Float.NaN);
    attrs.put("atomicNum", new AtomicInteger(5));
    attrs.put("unsupportedSet", Set.of("a", "b"));
    Map<Object, Object> mapWithNullKey = new HashMap<>();
    mapWithNullKey.put(null, "ignored");
    mapWithNullKey.put("ok", "yes");
    attrs.put("weirdMap", mapWithNullKey);
    Item item = itemWith(attrs);

    // Unreferenced non-finite/unsupported attributes do not break unrelated checks
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("item_exists()"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("status == 'OPEN'"), item));
    // Referenced non-finite or unsupported attributes evaluate cleanly without throwing
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("nanVal == 1"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("infVal > 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("negInfVal < 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("floatNan == 0"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("atomicNum == 5"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("unsupportedSet == 'a'"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("weirdMap.ok == 'yes'"), item));

    // Non-finite condition_params values never throw NumberFormatException
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status == params.x", Map.of("x", Double.NaN)), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(
            Condition.of("status == params.x", Map.of("x", Double.POSITIVE_INFINITY)), item));
  }

  @Test
  void functionsBeginsWithContainsSizeAndAttr() {
    Map<String, Object> attrs = new HashMap<>();
    attrs.put("email", "user@example.com");
    attrs.put("roles", List.of("admin", "editor"));
    attrs.put("nums", Arrays.asList(1.0, 2.0, null));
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
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("contains(nums, 2)"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("contains(nums, null)"), item));
    assertFalse(
        ConditionExpressionEvaluator.evaluate(Condition.of("contains(roles, 'guest')"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("contains(count, 4)"), item));

    // size
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("size(roles) == 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("size(meta) == 2"), item));
    assertTrue(ConditionExpressionEvaluator.evaluate(Condition.of("size(email) == 16"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("size(count) == 2"), item));
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("size(missing) == 0"), item));

    // attr(...) for hyphenated keys, reserved keywords, explicit null leaf, and null item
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
    assertFalse(ConditionExpressionEvaluator.evaluate(Condition.of("attr('x') == 'y'"), null));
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
  void validationRejectsParamsWithoutExpressionOversizedAndTooDeepExpressions() {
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

    // Exceeds MAX_RECURSION_DEPTH (64) via chained logical operators
    StringBuilder deeplyNested = new StringBuilder("a == 1");
    for (int i = 0; i < ConditionExpressionEvaluator.MAX_RECURSION_DEPTH + 5; i++) {
      deeplyNested.append(" && a == 1");
    }
    List<ValidationResult> depthErrors =
        ConditionExpressionEvaluator.validate(Optional.of(deeplyNested.toString()), false);
    assertFalse(depthErrors.isEmpty());
    assertTrue(depthErrors.get(0).errorMessage().contains("maximum nesting depth"));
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
        "null",
        "1 + 1",
        "1 - 1",
        "-5",
        "+5",
        "size(roles)",
        "0x == 1",
        "1e9999999999 == 1",
        "1e-2147483649 == 1",
        "size(+)",
        "size(-)",
        "attribute_exists(!)",
        "item_exists(NOT)",
        "contains(-)",
        "a[()]",
        "a[(1])",
        "contains(a[1), 'x')",
        "attribute_exists(a, b[()])",
        "item_exists(,)",
        "item_exists(())",
        "size(a, +) == 5",
        "contains(a, b, +)",
        "a.(1+2)",
        "a.size(x)",
        "a[]",
        "a[1, 2]",
        "status == 'OPEN' AND flag == NOT otherFlag",
        "status == 'OPEN' OR flag == NOT otherFlag",
        "flag == NOT otherFlag",
        "a == 1 && !NOT false",
        "!NOT a",
        "a + NOT b",
        "-NOT a",
        "contains(arr, = 1, 'x')",
        "contains(arr, (= 'x'), 'y')",
        "contains(arr, (OR true), 'y')",
        "begins_with(obj.e, = 'hello', 'he')",
        "attribute_exists(obj, .e)",
        "size(obj, .e) == 5",
        "contains(arr 'x')",
        "begins_with('hello' 'he')",
        "attr('obj' 'e') == 1",
        "contains(arr[0] 'x')",
        "contains(arr[0 1])",
        "123.foo == 1",
        "'abc'.foo == 1",
        "a !b",
        "a NOT b",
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
