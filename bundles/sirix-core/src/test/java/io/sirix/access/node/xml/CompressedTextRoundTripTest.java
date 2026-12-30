/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.node.xml;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.Compression;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * With text compression a text, a comment and a processing instruction of every length read back
 * exactly (TXN-921).
 */
final class CompressedTextRoundTripTest {

  private static final int[] LENGTHS = {1, 10, 11, 12, 500, 1_400, 1_500, 1_550, 1_600, 2_000, 4_096, 9_000, 70_000};

  @TempDir
  Path directory;

  /**
   * Letters without repetition compress badly, so the stored length follows the length of the text.
   */
  private static String text(final int length, final long seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final StringBuilder text = new StringBuilder(length);
    while (text.length() < length) {
      text.append((char) ('!' + random.nextInt(90)));
    }
    return text.toString().replace('-', '_').replace('?', '_');
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-921")
  void everyLengthReadsBackAfterCommitsAndAReopen(final VersioningType versioning) {
    final Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final List<List<String>> revisions = new ArrayList<>();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("data").useTextCompression(true).versioningApproach(versioning).build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        final long root = writer.getNodeKey();
        final List<String> values = new ArrayList<>();
        for (final int length : LENGTHS) {
          writer.moveTo(root);
          writer.insertCommentAsFirstChild(text(length, length));
          writer.insertPIAsRightSibling("target", text(length, length + 1));
          writer.insertTextAsRightSibling(text(length, length + 2));
          values.addAll(0, List.of(text(length, length), text(length, length + 1), text(length, length + 2)));
        }
        writer.commit();
        revisions.add(List.copyOf(values));

        // The second revision rewrites the pages around one changed value.
        writer.moveTo(root);
        writer.moveToFirstChild();
        writer.setValue(text(3_000, 99));
        values.set(0, text(3_000, 99));
        writer.commit();
        revisions.add(List.copyOf(values));
        check(session, revisions);
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("data")) {
      check(session, revisions);
    }
  }

  private static void check(final XmlResourceSession session, final List<List<String>> revisions) {
    for (int revision = 1; revision <= revisions.size(); revision++) {
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        final List<String> read = new ArrayList<>();
        assertTrue(reader.moveToFirstChild());
        do {
          read.add(reader.getValue());
        } while (reader.moveToRightSibling());
        assertEquals(revisions.get(revision - 1), read);
      }
    }
  }

  /** Readers decompress at the same time; each must get its own value. */
  @Test
  @Verifies("TXN-921")
  void threadsDoNotShareTheStateOfAValue() throws Exception {
    try (final ExecutorService threads = Executors.newFixedThreadPool(4)) {
      final List<Future<Void>> results = new ArrayList<>();
      for (int thread = 0; thread < 4; thread++) {
        final byte[] value = text(5_000, thread).getBytes(StandardCharsets.UTF_8);
        final Callable<Void> reader = () -> {
          for (int round = 0; round < 500; round++) {
            assertArrayEquals(value, Compression.decompress(Compression.compress(value, -1)));
          }
          return null;
        };
        results.add(threads.submit(reader));
      }
      for (final Future<Void> result : results) {
        result.get();
      }
    }
  }

  /** A value cut off anywhere is refused; the reader must not wait for the missing rest. */
  @Test
  @Verifies("TXN-921")
  void aCompressedValueThatEndsEarlyIsRefused() {
    final byte[] compressed = Compression.compress(text(200, 1).getBytes(StandardCharsets.UTF_8), -1);
    assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
      for (int length = 0; length < compressed.length; length++) {
        final byte[] cut = Arrays.copyOf(compressed, length);
        assertThrows(IllegalStateException.class, () -> Compression.decompress(cut));
      }
    });
  }
}
