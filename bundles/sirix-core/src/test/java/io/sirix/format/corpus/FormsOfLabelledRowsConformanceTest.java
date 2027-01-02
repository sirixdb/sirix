/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format.corpus;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Random;
import java.util.SortedSet;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-405: the labels and the hashes of a row page stand in front of its columns (FMT-262). Whoever lists the forms of a store
 * reads over them, so the same records have the same columns in the list with them and without.
 */
@Verifies("FMT-405")
final class FormsOfLabelledRowsConformanceTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  private static String document() {
    final Random random = new Random(5);
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < 1_500; i++) {
      document.append(i == 0
          ? "{"
          : ",{").append("\"id\":").append(i * 7)
              .append(",\"amount\":\"").append(random.nextInt(1 << 30)).append(".25\"")
              .append(",\"rate\":\"").append(987_654 >>> random.nextInt(3)).append(".4321\"")
              .append(",\"branch\":\"").append(9_876_543_210_123L >>> random.nextInt(3)).append('"')
              .append(",\"code\":\"").append(Long.toHexString(random.nextLong())).append('"')
              .append(",\"note\":\"Note ").append(i).append(" of ").append(random.nextInt()).append("\"}");
    }
    return document.append(']').toString();
  }

  private SortedSet<String> forms(final String name, final boolean labels, final HashType hashes) throws IOException {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(labels).hashType(hashes).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document()));
      }
    }
    return FormsOfResource.of(path.resolve("resources").resolve(RESOURCE));
  }

  private static SortedSet<String> columns(final SortedSet<String> forms) {
    final SortedSet<String> columns = new TreeSet<>(forms);
    columns.removeIf(form -> !form.startsWith("row-text:") && !form.startsWith("row-number:"));
    return columns;
  }

  @Test
  void theColumnsBehindLabelsAndHashesAreTheSame() throws IOException {
    final SortedSet<String> plain = forms("plain", false, HashType.NONE);
    final SortedSet<String> labelled = forms("labels", true, HashType.NONE);
    final SortedSet<String> hashed = forms("hashes", false, HashType.ROLLING);
    final SortedSet<String> both = forms("both", true, HashType.ROLLING);
    assertTrue(columns(plain).size() > 4, () -> "too few forms to compare: " + plain);
    assertEquals(columns(plain), columns(labelled));
    assertEquals(columns(plain), columns(hashed));
    assertEquals(columns(plain), columns(both));
    assertTrue(labelled.contains("RowPageLayout.FLAG_LABELS") && both.contains("RowPageLayout.FLAG_LABELS"));
    assertTrue(hashed.contains("RowPageLayout.FLAG_HASHES") && both.contains("RowPageLayout.FLAG_HASHES"));
  }
}
