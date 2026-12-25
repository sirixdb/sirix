package io.sirix.transfer;

import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Over random histories of a JSON resource, exported and imported:
 *
 * <ul>
 * <li>every revision of the copy is the document of a plain model that never saw a store;</li>
 * <li>every read, comparison, index and history question has the answer of the source;</li>
 * <li>an export of the copy has the bytes of the export;</li>
 * <li>both accept the same next commit and allocate the same node keys for it.</li>
 * </ul>
 */
@Verifies("FMT-402")
@Verifies("FMT-602")
@Verifies("FMT-603")
@Verifies("FMT-604")
class HistoryTransferPropertyTest {

  @Provide
  Arbitrary<RandomHistory> histories() {
    return RandomHistory.histories();
  }

  @Property(tries = 120, shrinking = ShrinkingMode.BOUNDED)
  void theCopyAnswersEveryQuestionLikeTheSource(@ForAll("histories") final RandomHistory history) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-transfer-");
    try {
      final Path source = directory.resolve("source");
      final Path copy = directory.resolve("copy");
      final List<String> model = history.write(source);
      final byte[] export = export(source);
      Databases.clearGlobalCaches();
      final var created = new HistoryImport(new ByteArrayInputStream(export)).into(copy);
      assertEquals(List.of(new TransferredResource(RandomHistory.RESOURCE, model.size() - 1)), created);
      Databases.clearGlobalCaches();
      assertEquals(new String(export, StandardCharsets.UTF_8), new String(export(copy), StandardCharsets.UTF_8));
      try (var sourceDatabase = Databases.openJsonDatabase(source);
          var copyDatabase = Databases.openJsonDatabase(copy);
          var original = sourceDatabase.beginResourceSession(RandomHistory.RESOURCE);
          var copied = copyDatabase.beginResourceSession(RandomHistory.RESOURCE)) {
        for (int revision = 0; revision < model.size(); revision++) {
          assertEquals(model.get(revision), SameAnswers.text(original, revision, false), "source " + revision);
          assertEquals(model.get(revision), SameAnswers.text(copied, revision, false), "copy " + revision);
        }
        SameAnswers.assertSame(original, copied);
        try (var next = original.beginNodeTrx(); var nextOfCopy = copied.beginNodeTrx()) {
          assertEquals(insertedKey(next), insertedKey(nextOfCopy));
        }
      }
      assertEquals(content(export(source)), content(export(copy)));
    } finally {
      delete(directory);
    }
  }

  private static long insertedKey(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    if (writer.moveToFirstChild()) {
      writer.remove();
    }
    writer.moveToDocumentRoot();
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"BB\":[1,{\"new\":\"x\"}]}"),
        JsonNodeTrx.Commit.NO);
    writer.moveToFirstChild();
    final long key = writer.getNodeKey();
    writer.commit("next");
    return key;
  }

  /** The lines without those that hold a commit time, an author or a digest: the two next commits differ there. */
  private static List<String> content(final byte[] export) {
    return new String(export, StandardCharsets.UTF_8).lines()
                                                     .filter(line -> !line.startsWith("{\"revision\"")
                                                         && !line.startsWith("{\"check\"")
                                                         && !line.startsWith("{\"end\""))
                                                     .toList();
  }

  static byte[] export(final Path path) throws IOException {
    final var out = new ByteArrayOutputStream();
    try (var database = Databases.openJsonDatabase(path)) {
      new HistoryExport(database).write(out);
    }
    return out.toByteArray();
  }

  private static void delete(final Path directory) throws IOException {
    try (var paths = Files.walk(directory)) {
      for (final Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(path);
      }
    }
  }
}
