package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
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
    final Path home = Files.createDirectory(directory.resolve(member.name()));
    member.script().write(home);
    final List<String> answers = CorpusReader.answers(home);
    for (int index = 0; index < 3; index++) {
      final String marker = " index VECTOR " + index + " near ";
      final List<String> nearest = answers.stream().filter(answer -> answer.contains(marker)).toList();
      assertEquals(3, nearest.size());
      assertTrue(nearest.stream().noneMatch(answer -> answer.endsWith(": [] []")));
    }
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
