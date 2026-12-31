package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;

@Verifies("FMT-407")
@Tag("heavy")
final class CorpusVectorDigestTest {
  @TempDir
  Path directory;

  @Test
  void onlyTheVectorAnswerFileChangesFromTheReaderWithoutExplicitDefinitions() throws Exception {
    CorpusGenerator.generate(directory, member -> true);
    final List<String> changed = new ArrayList<>();
    assertEquals(70, CorpusMembers.all().size());
    for (final CorpusMember member : CorpusMembers.all()) {
      final Path home = directory.resolve(member.name());
      final Path answers = home.resolve(CorpusReader.ANSWERS);
      final String repaired = Files.readString(answers);
      // Opening a deterministic id already claimed by an archive test legitimately re-keys it.
      // Settle that identity before measuring the difference between the two reader modes.
      CorpusReader.answers(home);
      final List<String> after = CorpusFiles.digest(member, home);
      final List<String> previous = CorpusReader.answers(home, List.of());
      Files.writeString(answers, previous.isEmpty()
          ? ""
          : String.join("\n", previous) + '\n');
      final List<String> before = CorpusFiles.digest(member, home);
      for (int i = 0; i < before.size(); i++) {
        if (!before.get(i).equals(after.get(i)))
          changed.add(after.get(i).split(" ")[0]);
      }
      Files.writeString(answers, repaired);
    }
    assertEquals(List.of("json-vector-index/" + CorpusReader.ANSWERS), changed);
  }
}
