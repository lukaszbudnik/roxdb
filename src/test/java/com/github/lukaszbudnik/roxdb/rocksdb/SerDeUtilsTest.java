package com.github.lukaszbudnik.roxdb.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SerDeUtilsTest {

  // Kryo bytes of the attributes below, as stored on disk by roxdb before per-thread Kryo and the
  // ArrayList registration. Values written by older releases must keep reading, and list-free
  // items must keep their bytes so older releases can still read them.
  private static final String GOLDEN =
      "06037374f20368656c6cef03626f6fec0501036e75ec00036f62ea0b0303827303827803826e0a000000000000f83f036e75ed0a0000000000004540";

  @Test
  void storedBytesUnchangedForListFreeItems() {
    // given
    Map<String, Object> nested = new HashMap<>();
    nested.put("s", "x");
    nested.put("n", 1.5);
    Map<String, Object> attributes = new HashMap<>();
    attributes.put("str", "hello");
    attributes.put("num", 42.0);
    attributes.put("bool", true);
    attributes.put("nul", null);
    attributes.put("obj", nested);

    // when
    byte[] serialized = SerDeUtils.serializeAttributes(new Item(new Key("p", "s"), attributes));
    Map<String, Object> deserialized =
        SerDeUtils.deserializeAttributes(HexFormat.of().parseHex(GOLDEN));

    // then
    assertEquals(GOLDEN, HexFormat.of().formatHex(serialized));
    assertEquals(attributes, deserialized);
  }
}
