package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-408: the freeze writes complete archives once, and nothing at all when something is wrong.
 */
@Verifies("FMT-408")
@DisplayName("Freeze of the corpus")
final class CorpusFreezeTest {

  /**
   * Members with a path in the settings that a reader follows, with a hidden second resource, and of
   * XML.
   */
  private static final Set<String> SMALL =
      Set.of("json-empty-array", "json-encrypted", "json-temporal-aggregate", "xml-reverted");

  @TempDir
  Path temporary;

  private static List<CorpusMember> small() {
    return CorpusMembers.all().stream().filter(member -> SMALL.contains(member.name())).toList();
  }

  private static CorpusInventory inventoryWith(final String replaced, final String by) throws IOException {
    return CorpusInventory.parse(Files.readAllLines(CorpusInventory.repository().resolve(CorpusInventory.FILE))
                                      .stream()
                                      .map(line -> line.replace(replaced, by))
                                      .toList());
  }

  private static CorpusInventory inventoryWithoutOpenRows() throws IOException {
    return inventoryWith("| open: ", "| left out: ");
  }

  private void assertNothingWritten() throws IOException {
    try (Stream<Path> files = Files.list(temporary)) {
      assertEquals(List.of(), files.toList());
    }
  }

  @Test
  void theArchivesAreCompleteReadableAndSayNothingAboutTheMachine() throws Exception {
    final Path release = temporary.resolve("1.0");
    CorpusFreeze.freeze(release, inventoryWithoutOpenRows(), small(), CorpusFreeze.MAX_BYTES);

    assertEquals(List.of("SHA256SUMS", "json-empty-array.zip", "json-encrypted.zip", "json-temporal-aggregate.zip",
        "xml-reverted.zip"), CorpusFiles.files(release));
    final Map<String, String> sums = CorpusFiles.sums(release);
    assertEquals(4, sums.size());
    assertEquals(sums, CorpusFiles.actualSums(release));
    final List<Path> archives = CorpusFreeze.archives(temporary);
    assertEquals(4, archives.size());
    for (final Path archive : archives) {
      final Path store = temporary.resolve(CorpusFreeze.memberOf(archive));
      CorpusFiles.unpack(archive, store);
      for (final String file : CorpusFiles.files(store)) {
        final String content = new String(Files.readAllBytes(store.resolve(file)), StandardCharsets.ISO_8859_1);
        assertFalse(content.contains("sirix-corpus-freeze"), file);
      }
      CorpusFiles.relocate(store, store.toString());
      assertEquals(List.of(), CorpusReader.check(store));
    }

    final Path archive = archives.getFirst();
    Files.write(archive, new byte[] {0}, StandardOpenOption.APPEND);
    assertNotEquals(sums, CorpusFiles.actualSums(release));

    assertThrows(FileAlreadyExistsException.class,
        () -> CorpusFreeze.freeze(release, inventoryWithoutOpenRows(), small(), CorpusFreeze.MAX_BYTES));
  }

  @Test
  void anOpenRowStopsTheFreeze() throws IOException {
    final CorpusInventory inventory = inventoryWith("| left out: ", "| open: ");
    final IllegalStateException refused = assertThrows(IllegalStateException.class,
        () -> CorpusFreeze.freeze(temporary.resolve("1.0"), inventory, small(), CorpusFreeze.MAX_BYTES));
    assertTrue(Objects.requireNonNull(refused.getMessage()).contains("NodeKind.VALUE_DICTIONARY_COLLISION"),
        refused::getMessage);
    assertNothingWritten();
  }

  @Test
  void aMemberThatDoesNotFitTheInventoryStopsTheFreeze() throws IOException {
    final CorpusInventory inventory = CorpusInventory.parse(
        Files.readAllLines(CorpusInventory.repository().resolve(CorpusInventory.FILE))
             .stream()
             .filter(line -> !line.contains("| open: ") && !line.startsWith("| `extreme:empty-document`"))
             .toList());
    final IllegalStateException refused = assertThrows(IllegalStateException.class,
        () -> CorpusFreeze.freeze(temporary.resolve("1.0"), inventory,
            small().stream().filter(member -> member.name().equals("json-empty-array")).toList(),
            CorpusFreeze.MAX_BYTES));
    assertTrue(Objects.requireNonNull(refused.getMessage()).contains("json-empty-array holds extreme:empty-document"),
        refused::getMessage);
    assertNothingWritten();
  }

  @Test
  void archivesThatAreTooLargeStopTheFreeze() throws IOException {
    assertEquals(8 * 1024 * 1024, CorpusFreeze.MAX_BYTES);
    final CorpusInventory inventory = inventoryWithoutOpenRows();
    final IllegalStateException refused =
        assertThrows(IllegalStateException.class, () -> CorpusFreeze.freeze(temporary.resolve("1.0"), inventory,
            small().stream().filter(member -> member.name().equals("json-empty-array")).toList(), 1_000));
    assertTrue(Objects.requireNonNull(refused.getMessage()).contains("more than 1000"), refused::getMessage);
    assertNothingWritten();
  }

  @Test
  void thereIsNothingToFreezeWhenEveryMemberIsFrozen() throws IOException {
    final CorpusInventory inventory = inventoryWithoutOpenRows();
    assertThrows(IllegalStateException.class,
        () -> CorpusFreeze.freeze(temporary.resolve("1.0"), inventory, List.of(), CorpusFreeze.MAX_BYTES));
    assertNothingWritten();
  }

  @Test
  void theCommandWantsTheNumberOfARelease() {
    for (final String[] arguments : new String[][] {{}, {"1"}, {"../1.0"}, {"1.0", "1.1"}, {"1.0.0"}}) {
      assertThrows(IllegalArgumentException.class, () -> CorpusFreeze.main(arguments));
    }
  }
}
