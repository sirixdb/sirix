package io.sirix.query.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;

/**
 * CONF-110 where a store's settings meet the choices of one {@code xn:store} or {@code xn:load}
 * call: a choice the call makes replaces the store's setting for the resources of that call, a
 * choice it does not make keeps it, and the two together never ask for node hashes without
 * descendant counts.
 *
 * <p>
 * The expected settings are written out member by member. Every other setting of the store is
 * unchanged by a call, whatever it chooses.
 */
final class XmlResourceOptionsTest {

  private static XmlResourceOptions store(final HashType hashType, final boolean descendantCounts) {
    return new XmlResourceOptions(StorageType.FILE_CHANNEL, true, false, true, hashType, descendantCounts,
        VersioningType.SLIDING_SNAPSHOT, true, 262_144, null);
  }

  private static XmlStoreOptions call(final String member, final Sequence value) {
    return XmlStoreOptions.of(new ArrayObject(new QNm[] {new QNm(member)}, new Sequence[] {value}), "xn:store");
  }

  @Test
  void theOptionsObjectCarriesTheChoiceOrNone() {
    assertEquals(Boolean.FALSE, call("descendantCounts", Bool.FALSE).descendantCounts());
    assertEquals(Boolean.TRUE, call("descendantCounts", Bool.TRUE).descendantCounts());
    assertNull(call("descendantCounts", Bool.TRUE).hashType(), "a call that chooses the counts chooses no hash kind");
    assertNull(call("hashType", new Str("ROLLING")).descendantCounts(),
        "a call that chooses the hash kind chooses no counts");
    assertEquals(HashType.ROLLING, call("hashType", new Str("ROLLING")).hashType());
    assertNull(XmlStoreOptions.none().descendantCounts());
    assertNull(XmlStoreOptions.none().hashType());
  }

  @Test
  void aCallWithoutAChoiceKeepsTheStoreSettings() {
    for (final boolean counts : new boolean[] {true, false}) {
      final XmlResourceOptions settings = store(HashType.NONE, counts);
      assertSame(settings, settings.with(XmlStoreOptions.none()), "counts=" + counts);
      assertSame(settings, settings.with(XmlStoreOptions.ofCommit("message", null)), "counts=" + counts);
    }
    final XmlResourceOptions hashed = store(HashType.ROLLING, true);
    assertSame(hashed, hashed.with(XmlStoreOptions.none()));
  }

  @Test
  void aChoiceEqualToTheStoreSettingChangesNothing() {
    final XmlResourceOptions settings = store(HashType.NONE, false);
    assertEquals(settings, settings.with(call("descendantCounts", Bool.FALSE)));
    assertEquals(settings, settings.with(call("hashType", new Str("NONE"))));
  }

  @Test
  void theChoiceOfCountsReplacesTheStoreSettingAndNoOther() {
    assertEquals(store(HashType.NONE, false), store(HashType.NONE, true).with(call("descendantCounts", Bool.FALSE)));
    assertEquals(store(HashType.NONE, true), store(HashType.NONE, false).with(call("descendantCounts", Bool.TRUE)));
    assertEquals(store(HashType.ROLLING, true),
        store(HashType.ROLLING, true).with(call("descendantCounts", Bool.TRUE)));
  }

  @Test
  void theChoiceOfTheHashKindReplacesTheStoreSettingAndNoOther() {
    assertEquals(store(HashType.ROLLING, true), store(HashType.NONE, true).with(call("hashType", new Str("ROLLING"))));
    assertEquals(store(HashType.NONE, true), store(HashType.ROLLING, true).with(call("hashType", new Str("NONE"))));
    assertEquals(store(HashType.NONE, false), store(HashType.NONE, false).with(call("hashType", new Str("NONE"))));
  }

  @Test
  void hashesWithoutCountsAreRefusedWhicheverSideChoseThem() {
    final QueryException storeHashes = assertThrows(QueryException.class,
        () -> store(HashType.ROLLING, true).with(call("descendantCounts", Bool.FALSE)));
    assertNamesBothSettings(storeHashes);
    final QueryException callHashes = assertThrows(QueryException.class,
        () -> store(HashType.NONE, false).with(call("hashType", new Str("ROLLING"))));
    assertNamesBothSettings(callHashes);
  }

  private static void assertNamesBothSettings(final QueryException refused) {
    final String message = refused.getMessage();
    assertTrue(message.contains("hashType") && message.contains("descendantCounts"),
        "the refusal names hashType and descendantCounts: " + message);
  }
}
