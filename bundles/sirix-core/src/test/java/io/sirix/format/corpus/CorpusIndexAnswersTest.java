package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import io.sirix.access.Databases;
import io.sirix.index.IndexDef;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("FMT-407")
final class CorpusIndexAnswersTest {
  @TempDir
  Path directory;

  @Test
  void everyVectorDistanceAnswersAfterReopening() throws Exception {
    final CorpusMember member = CorpusMembers.all()
                                             .stream()
                                             .filter(candidate -> candidate.name().equals("json-vector-index"))
                                             .findFirst()
                                             .orElseThrow();
    List<String> first = null;
    for (int run = 0; run < 3; run++) {
      final Path home = Files.createDirectory(directory.resolve("run-" + run));
      member.script().write(home);
      final List<String> answers =
          CorpusReader.answers(home).stream().filter(answer -> answer.contains(" index VECTOR ")).toList();
      assertEquals(9, answers.size());
      for (int id = 0; id < 3; id++) {
        final String marker = " index VECTOR " + id + " near ";
        assertEquals(3L, answers.stream().filter(answer -> answer.contains(marker)).count());
      }
      assertEquals(0,
          CorpusReader.answers(home, List.of()).stream().filter(answer -> answer.contains(" index VECTOR ")).count());
      if (first != null)
        assertEquals(first, answers);
      first = answers;
      try (var database = Databases.openJsonDatabase(home.resolve(CorpusHistory.STORE), CorpusHistory.USER);
          var session = database.beginResourceSession(CorpusHistory.RESOURCE);
          var trx = session.beginNodeReadOnlyTrx()) {
        final SplittableRandom random = new SplittableRandom(0x5349524958444221L);
        for (final IndexDef definition : member.explicitIndexes()) {
          final float[][] points = new float[40][4];
          for (int i = 0; i < 40; i++) {
            points[i] =
                new float[] {random.nextInt(100), random.nextInt(100), random.nextInt(100), 1 + random.nextInt(100)};
          }
          for (final float[] query : new float[][] {{1, 2, 3, 4}, {50, 50, 50, 50}, {99, 1, 99, 1}}) {
            final var found = new JsonVectorIndexImpl().searchKnn(trx.getStorageEngineReader(), definition, query, 3);
            final List<Integer> expected = new ArrayList<>();
            for (int i = 0; i < 40; i++)
              if (i != 2)
                expected.add(i);
            expected.sort(Comparator.comparingDouble(key -> distance(points[key], query, definition.getID())));
            for (int i = 0; i < 3; i++) {
              final int key = (int) found.nodeKeys()[i];
              assertTrue(key >= 0 && key < 40 && key != 2);
              assertEquals(distance(points[key], query, definition.getID()), found.distances()[i], 0.0001);
              if (definition.getID() != 2)
                assertEquals(expected.get(i).longValue(), found.nodeKeys()[i]);
            }
          }
        }
      }
    }
  }

  private static double distance(final float[] a, final float[] b, final int metric) {
    double squared = 0, dot = 0, normA = 0, normB = 0;
    for (int i = 0; i < 4; i++) {
      squared += (a[i] - b[i]) * (a[i] - b[i]);
      dot += a[i] * b[i];
      normA += a[i] * a[i];
      normB += b[i] * b[i];
    }
    return metric == 0
        ? Math.sqrt(squared)
        : metric == 1
            ? 1 - dot / Math.sqrt(normA * normB)
            : 1 - dot;
  }

  @Test
  void temporalAnswersIncludeEveryActiveGroupAndMaximum() throws Exception {
    final CorpusMember member = CorpusMembers.all()
                                             .stream()
                                             .filter(candidate -> candidate.name().equals("json-temporal-aggregate"))
                                             .findFirst()
                                             .orElseThrow();
    final Path home = Files.createDirectory(directory.resolve(member.name()));
    member.script().write(home);
    final List<String> answers = CorpusReader.answers(home);
    assertTrue(answers.stream().anyMatch(answer -> answer.contains(" group group-0:")));
    assertTrue(answers.stream()
                      .filter(answer -> answer.contains(" index TEMPORAL_AGGREGATE "))
                      .allMatch(answer -> answer.contains(", max ")));
  }
}
