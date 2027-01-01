/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.brackit.query.atomic.QNm;
import io.sirix.spec.Verifies;
import java.util.Arrays;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AddLifecycleHook;

/**
 * The rules FMT-305 sets for the key of a local name: every name has one, reads back, and is
 * separable.
 */
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class NameKeyEveryNamePropertyTest {

  @Property
  @Verifies("FMT-305")
  void aNameReadsBackFromItsKey(@ForAll("names") final QNm name) {
    final byte[] key = key(name);
    final QNm read = NameKeySerializer.INSTANCE.deserialize(key, 0, key.length);
    assertEquals(name.getLocalName(), read.getLocalName());
    assertEquals(name.getNamespaceURI(), read.getNamespaceURI());
  }

  /**
   * The chunk number behind the name begins with zeros, so two keys must differ in more than zeros at
   * their end.
   */
  @Property
  @Verifies("FMT-305")
  void differentNamesDifferInMoreThanZerosAtTheEnd(@ForAll("names") final QNm first,
      @ForAll("names") final QNm second) {
    final byte[] one = key(first);
    final byte[] other = key(second);
    final int length = Math.max(one.length, other.length);
    final boolean sameName =
        first.getLocalName().equals(second.getLocalName()) && first.getNamespaceURI().equals(second.getNamespaceURI());
    assertEquals(sameName, Arrays.equals(Arrays.copyOf(one, length), Arrays.copyOf(other, length)));
  }

  /** The search for a name that no document can hold must not find the name with a question mark. */
  @Property
  @Verifies("TXN-921")
  void halfAPairDoesNotLookLikeAnotherName(@ForAll("half") final char half) {
    assertFalse(Arrays.equals(key(new QNm("a?")), key(new QNm("a" + half))));
  }

  @Provide
  Arbitrary<QNm> names() {
    final Arbitrary<String> locals =
        Arbitraries.strings().withChars('\0', '\1', 'a', '?', '\u007F', '\u0080', '\u00FF', '\uFFFD').ofMaxLength(4);
    final Arbitrary<String> uris = Arbitraries.of("", "u", "u\0", "\u00FC");
    return Combinators.combine(uris, locals).as((uri, local) -> new QNm(uri, "", local));
  }

  @Provide
  Arbitrary<Character> half() {
    return Arbitraries.chars().range('\uD800', '\uDFFF');
  }

  private static byte[] key(final QNm name) {
    final byte[] key = new byte[NameKeySerializer.INSTANCE.maxSerializedLength(name)];
    return Arrays.copyOf(key, NameKeySerializer.INSTANCE.serialize(name, key, 0));
  }
}
