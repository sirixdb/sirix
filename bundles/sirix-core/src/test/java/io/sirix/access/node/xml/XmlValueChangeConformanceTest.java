/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */

package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-273: the value and the label of a node that has a value, after the value was changed, from the store that was
 * closed and opened again. Every kind with a value is taken in every place that a record can have: in the heap of a
 * page, as a record of its own in a page, in an overflow page. So the old and the new value have each of these sizes.
 * The change is in the transaction that made the node or in a later one, the texts are compressed or not, and the
 * resource has labels and hashes or not.
 */
final class XmlValueChangeConformanceTest {

  /** In the heap; beyond the heap form but below an overflow page; an overflow page. */
  private static final int[] SIZES = {0, 5, 40, 980, 3_000, 40_000};

  private static final String NAME = "values";

  @TempDir
  private Path temporary;

  private record Settings(boolean compression, boolean labels, HashType hashes, boolean laterTransaction) {
  }

  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"TEXT", "COMMENT", "PROCESSING_INSTRUCTION", "ATTRIBUTE"})
  @DisplayName("FMT-273: a changed value and the label of its node come back from every place of a record")
  void aChangedValueComesBack(final NodeKind kind) {
    final List<Settings> all = new ArrayList<>();
    for (final boolean compression : new boolean[] {false, true}) {
      for (final boolean labels : new boolean[] {false, true}) {
        for (final HashType hashes : new HashType[] {HashType.NONE, HashType.ROLLING}) {
          for (final boolean later : new boolean[] {false, true}) {
            all.add(new Settings(compression, labels, hashes, later));
          }
        }
      }
    }
    assertAll(all.stream().map(settings -> () -> aChangedValueComesBack(kind, settings)));
  }

  private void aChangedValueComesBack(final NodeKind kind, final Settings settings) {
    final Path path = temporary.resolve(settings.toString().replaceAll("\\W", ""));
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final List<String> after = new ArrayList<>();
    final List<String> labels = new ArrayList<>();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(NAME)
                                                   .useTextCompression(settings.compression)
                                                   .useDeweyIDs(settings.labels)
                                                   .hashType(settings.hashes)
                                                   .build());
      try (final XmlResourceSession session = database.beginResourceSession(NAME)) {
        final List<Long> keys = new ArrayList<>();
        final List<String> second = new ArrayList<>();
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm("r"));
          final long root = writer.getNodeKey();
          for (final int before : SIZES) {
            for (final int now : SIZES) {
              if (kind == NodeKind.TEXT && (before == 0 || now == 0)) {
                continue; // a text without a character is no node
              }
              writer.moveTo(root);
              writer.insertElementAsFirstChild(new QNm("e"));
              insert(writer, kind, text(before, 1));
              keys.add(writer.getNodeKey());
              labels.add(String.valueOf(writer.getDeweyID()));
              second.add(text(now, 2));
            }
          }
          if (settings.laterTransaction) {
            writer.commit();
          } else {
            change(writer, keys, second);
          }
        }
        if (settings.laterTransaction) {
          Databases.clearGlobalCaches();
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            change(writer, keys, second);
          }
        }
        after.addAll(second);
      }
    }

    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession(NAME);
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      int found = 0;
      for (long key = 1; key <= reader.getMaxNodeKey(); key++) {
        assertTrue(reader.moveTo(key), "node " + key);
        if (reader.getKind() == kind) {
          final String what = kind + " " + settings + " change " + found;
          assertEquals(after.get(found), reader.getValue(), what);
          assertEquals(labels.get(found), String.valueOf(reader.getDeweyID()), what);
          found++;
        }
      }
      assertEquals(after.size(), found, "nodes");
    }
  }

  private static void change(final XmlNodeTrx writer, final List<Long> keys, final List<String> values) {
    for (int i = 0; i < keys.size(); i++) {
      assertTrue(writer.moveTo(keys.get(i)));
      writer.setValue(values.get(i));
      assertEquals(values.get(i), writer.getValue(), "at once");
    }
    writer.commit();
  }

  private static void insert(final XmlNodeTrx writer, final NodeKind kind, final String value) {
    switch (kind) {
      case TEXT -> writer.insertTextAsFirstChild(value);
      case COMMENT -> writer.insertCommentAsFirstChild(value);
      case PROCESSING_INSTRUCTION -> writer.insertPIAsFirstChild("t", value);
      case ATTRIBUTE -> writer.insertAttribute(new QNm("a"), value);
      default -> throw new IllegalArgumentException(kind.name());
    }
  }

  /** Digits at random, which the compression makes shorter by half at most. */
  private static String text(final int length, final int turn) {
    final Random random = new Random(length * 31L + turn);
    final StringBuilder text = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      text.append((char) ('0' + random.nextInt(10)));
    }
    return text.toString();
  }
}
