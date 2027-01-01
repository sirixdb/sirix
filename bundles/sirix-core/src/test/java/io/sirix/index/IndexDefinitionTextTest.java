/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.exception.SirixUsageException;
import io.sirix.spec.Verifies;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * An index definition is stored as text, so it refuses what a text cannot hold exactly (TXN-921).
 */
final class IndexDefinitionTextTest {

  private static final QNm HALF = new QNm("a\uD800");
  private static final QNm PAIR = new QNm("a\uD83D\uDE00?");

  @Test
  @Verifies("TXN-921")
  void aNameWithHalfASurrogatePairIsRefused() {
    final Set<QNm> names = Set.of(PAIR, HALF);
    for (final IndexDef.DbType type : IndexDef.DbType.values()) {
      assertThrows(SirixUsageException.class, () -> IndexDefs.createSelectiveNameIdxDef(names, 0, type));
      assertThrows(SirixUsageException.class, () -> IndexDefs.createFilteredNameIdxDef(names, 0, type));
      assertTrue(IndexDefs.createSelectiveNameIdxDef(Set.of(PAIR), 0, type).getIncluded().contains(PAIR));
      assertTrue(IndexDefs.createFilteredNameIdxDef(Set.of(PAIR), 0, type).getExcluded().contains(PAIR));
    }
  }

  @Test
  @Verifies("TXN-921")
  void aPathWithHalfASurrogatePairIsRefused() {
    final Path<QNm> half = new Path<QNm>().childObjectField(PAIR).childObjectField(HALF);
    final Path<QNm> whole = new Path<QNm>().childObjectField(PAIR);
    final IndexDef.DbType json = IndexDef.DbType.JSON;
    final Set<Path<QNm>> paths = Set.of(whole, half);
    assertThrows(SirixUsageException.class, () -> IndexDefs.createPathIdxDef(paths, 0, json));
    assertThrows(SirixUsageException.class, () -> IndexDefs.createCASIdxDef(false, Type.STR, paths, 0, json));
    assertTrue(IndexDefs.createPathIdxDef(Set.of(whole), 0, json).getPaths().contains(whole));
    assertTrue(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(whole), 0, json).getPaths().contains(whole));
  }
}
