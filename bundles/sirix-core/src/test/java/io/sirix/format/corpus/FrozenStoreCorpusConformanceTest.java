package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-208 and FMT-405 to FMT-408: the corpus holds what the inventory says, every member answers as
 * recorded, and two runs of the generator write the same files.
 *
 * <p>
 * A member that a release froze is read from its archive. Every other member is written by a
 * process of its own under the process properties of its profile, and read here under the defaults.
 */
@Tag("heavy")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("Corpus of 1.0 stores")
final class FrozenStoreCorpusConformanceTest {

  private Path work;

  /** The stores to read: the frozen ones and, for the other members, those of the first run. */
  private final Map<String, Path> stores = new TreeMap<>();
  private Path firstRun;
  private Path secondRun;

  @BeforeAll
  void write() throws Exception {
    work = Files.createTempDirectory("sirix-corpus-test");
    firstRun = work.resolve("first");
    secondRun = work.resolve("second");
    // One after the other: a writer takes more than a gigabyte beside this process.
    CorpusGenerator.generate(firstRun, member -> true);
    CorpusGenerator.generate(secondRun, member -> true);
    for (final CorpusMember member : CorpusMembers.all()) {
      stores.put(member.name(), firstRun.resolve(member.name()));
    }
    for (final Path archive : CorpusFreeze.archives(CorpusInventory.repository().resolve(CorpusFreeze.RELEASES))) {
      final Path store = work.resolve("frozen-" + CorpusFreeze.memberOf(archive));
      CorpusFiles.unpack(archive, store);
      stores.put(CorpusFreeze.memberOf(archive), store);
    }
  }

  @AfterAll
  void delete() throws IOException {
    CorpusFiles.delete(work);
  }

  private static void assertNone(final List<String> problems) {
    assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
  }

  // ---------------------------------------------------------------------------------- inventory

  @Verifies("FMT-405")
  @Test
  void everyDeclaredFormHasARowAndEveryRowIsDeclared() throws IOException {
    assertNone(CorpusInventory.ofRepository().check(DeclaredForms.ofRunningEngine().names(), stores.keySet()));
  }

  @Verifies("FMT-405")
  @Test
  void everyMemberHoldsWhatTheInventorySays() throws IOException {
    final CorpusInventory inventory = CorpusInventory.ofRepository();
    final DeclaredForms declared = DeclaredForms.ofRunningEngine();
    final List<String> problems = new ArrayList<>();
    for (final Map.Entry<String, Path> store : stores.entrySet()) {
      problems.addAll(inventory.check(store.getKey(), StoredForms.ofMember(declared, store.getValue())));
    }
    assertNone(problems);
  }

  /** The forms were read from the pages by a reader that shares no code with this one (tools/format-reader). */
  @Verifies("FMT-405")
  @Test
  void aMemberHoldsNoColumnFormBeyondItsOwn() throws IOException {
    assertEquals(Set.of("StructuralKeyColumnCodec.FLAG_NODEKEY_PREDICTED", "PathNodeKeyRegion.COMPACT_MARKER",
        "PathNodeKeyRegion.FLAG_DICT_DELTA"), columnForms("xml-incremental"));
    assertEquals(
        Set.of("StructuralKeyColumnCodec.FLAG_NODEKEY_PREDICTED", "StructuralKeyColumnCodec.FLAG_CONSTANT",
            "StructuralKeyColumnCodec.FLAG_SEQUENTIAL_PLUS1", "StructuralKeyColumnCodec.FLAG_HAS_BITMAP",
            "StructuralKeyColumnCodec.FLAG_LANE_RUN_LENGTH", "PathNodeKeyRegion.COMPACT_MARKER",
            "PathNodeKeyRegion.FLAG_DICT_DELTA", "PathNodeKeyRegion.FLAG_LANE_DELTA_RLE"),
        columnForms("json-key-columns"));
  }

  private Set<String> columnForms(final String member) throws IOException {
    final Path store = Objects.requireNonNull(stores.get(member));
    final Set<String> forms = new HashSet<>(StoredForms.ofMember(DeclaredForms.ofRunningEngine(), store));
    forms.removeIf(form -> !form.startsWith("StructuralKeyColumnCodec.") && !form.startsWith("PathNodeKeyRegion."));
    return forms;
  }

  @Verifies("FMT-405")
  @Test
  void anUnlistedFormIsReported() throws IOException {
    final Set<String> declared = new HashSet<>(DeclaredForms.ofRunningEngine().names());
    assertTrue(declared.contains("PageKind.HOT_LEAF_PAGE"));
    assertTrue(declared.contains("setting:hashKind"));
    declared.add("PageKind.PAGE_OF_A_LATER_RELEASE");
    assertEquals(List.of("The code declares PageKind.PAGE_OF_A_LATER_RELEASE, the inventory does not list it"),
        CorpusInventory.ofRepository().check(declared, stores.keySet()));
  }

  // ------------------------------------------------------------------------------------ answers

  @Verifies("FMT-208")
  @Verifies("FMT-407")
  @Test
  void everyAnswerIsTheRecordedOne() throws IOException {
    final List<String> problems = new ArrayList<>();
    for (final Path store : stores.values()) {
      final Map<String, String> before = pages(store);
      problems.addAll(CorpusReader.check(store));
      assertEquals(before, pages(store), () -> "Reading changed " + store);
    }
    assertNone(problems);
  }

  /** The files with pages and revision records, and their digests. */
  private static Map<String, String> pages(final Path store) throws IOException {
    final Map<String, String> pages = new TreeMap<>();
    for (final String file : CorpusFiles.files(store)) {
      if (file.contains("/data/")) {
        pages.put(file, CorpusFiles.sha256(Files.readAllBytes(store.resolve(file))));
      }
    }
    assertFalse(pages.isEmpty(), () -> "No pages below " + store);
    return pages;
  }

  @Verifies("FMT-407")
  @Test
  void aReaderThatDiffersIsReported() throws IOException {
    final Path copy = copy("json-full-2");
    final Path answers = copy.resolve(CorpusReader.ANSWERS);
    final List<String> recorded = Files.readAllLines(answers);
    final List<String> changed = new ArrayList<>(recorded);
    changed.set(1, "another answer");
    changed.removeLast();
    Files.write(answers, changed);
    assertEquals(List.of("copy answers " + recorded.get(1) + ", recorded is another answer",
        "copy answers " + recorded.getLast() + ", recorded is nothing"), CorpusReader.check(copy));

    Files.write(answers, recorded);
    final Path expected = copy.resolve(CorpusHistory.EXPECTED);
    final String contents = Files.readString(expected);
    Files.writeString(expected, contents.replaceFirst("changed 0", "never written"));
    assertNotEquals(contents, Files.readString(expected));
    assertEquals(
        List.of("copy cannot be read: java.lang.IllegalStateException: Revision 2 does not hold what was written"),
        CorpusReader.check(copy));
  }

  /**
   * A store with a feature this reader does not know is a failure of the corpus and stays as it is.
   * The beacons are written by hand from FMT-107 and FMT-205.
   */
  @Verifies("FMT-208")
  @Verifies("FMT-407")
  @Test
  void aStoreThatIsRefusedIsReportedAndNotRepaired() throws IOException {
    final Path copy = copy("json-full-2");
    final Path data = copy.resolve(CorpusHistory.STORE)
                          .resolve("resources")
                          .resolve(CorpusHistory.RESOURCE)
                          .resolve("data")
                          .resolve("sirix.data");
    final ByteBuffer file = ByteBuffer.wrap(Files.readAllBytes(data)).order(ByteOrder.LITTLE_ENDIAN);
    final int unknownIncompatBit = 1 << 9;
    for (final int beacon : new int[] {4096, 8192}) {
      final int revisions = file.getInt(beacon + file.getInt(beacon));
      final byte[] uberPage = ByteBuffer.allocate(22)
                                        .order(ByteOrder.LITTLE_ENDIAN)
                                        .put(new byte[] {3, 0, (byte) 0x80, 14, (byte) 0xC1, 12})
                                        .putInt(unknownIncompatBit)
                                        .putInt(0)
                                        .putInt(0)
                                        .putInt(revisions)
                                        .array();
      file.putInt(beacon, uberPage.length).put(beacon + Integer.BYTES, uberPage);
      file.putLong(beacon + Integer.BYTES + uberPage.length,
          Long.reverseBytes(LongHashFunction.xx3().hashBytes(uberPage)));
    }
    Files.write(data, file.array());
    final Map<String, String> before = pages(copy);
    final List<String> problems = CorpusReader.check(copy);
    assertEquals(1, problems.size());
    assertTrue(problems.getFirst().contains("Unknown store feature bits in incompat: 0x200"), problems::getFirst);
    assertEquals(before, pages(copy));
  }

  private Path store(final String member) {
    return Objects.requireNonNull(stores.get(member), member);
  }

  private Path copy(final String member) throws IOException {
    final Path archive = Files.createTempDirectory(work, "copy").resolve("copy.zip");
    CorpusFiles.pack(store(member), archive);
    final Path copy = archive.resolveSibling("copy");
    CorpusFiles.unpack(archive, copy);
    return copy;
  }

  /** The same history gives the same answers whatever encodings its writer was told to use. */
  @Verifies("FMT-407")
  @Test
  void everyEncodingGivesTheSameAnswers() throws IOException {
    final List<String> optional =
        Files.readAllLines(store("json-profile-optional-lanes").resolve(CorpusReader.ANSWERS));
    assertEquals(withoutProjections(optional),
        withoutProjections(Files.readAllLines(store("json-profile-chunked").resolve(CorpusReader.ANSWERS))));
    // The projection of the chunked member has a segment dictionary, whose ids are not compared.
    assertEquals(optional, Files.readAllLines(store("json-profile-native-codec").resolve(CorpusReader.ANSWERS)));
  }

  private static List<String> withoutProjections(final List<String> answers) {
    final List<String> others = answers.stream().filter(line -> !line.contains(" index PROJECTION ")).toList();
    assertTrue(others.size() > 20);
    return others;
  }

  // ----------------------------------------------------------------------------- reproducibility

  @Verifies("FMT-406")
  @Test
  void twoRunsWriteTheSameFiles() throws IOException {
    final List<String> first = new ArrayList<>();
    final List<String> second = new ArrayList<>();
    for (final CorpusMember member : CorpusMembers.all()) {
      first.addAll(CorpusFiles.digest(member, firstRun.resolve(member.name())));
      second.addAll(CorpusFiles.digest(member, secondRun.resolve(member.name())));
    }
    assertEquals(String.join("\n", first), String.join("\n", second));
    final Set<String> varying = CorpusMembers.all()
                                             .stream()
                                             .filter(member -> !member.reproducible())
                                             .map(CorpusMember::name)
                                             .collect(Collectors.toSet());
    assertEquals(varying,
        first.stream()
             .filter(line -> line.contains(" varies "))
             .map(line -> line.substring(0, line.indexOf('/')))
             .collect(Collectors.toSet()));
  }

  // ------------------------------------------------------------------------------------- frozen

  /**
   * Empty until the freeze: then every release directory holds what its list says and nothing else.
   */
  @Verifies("FMT-408")
  @Test
  void everyFrozenFileIsUnchanged() throws IOException {
    final Path releases = CorpusInventory.repository().resolve(CorpusFreeze.RELEASES);
    final Set<Path> directories =
        CorpusFreeze.archives(releases).stream().map(Path::getParent).collect(Collectors.toSet());
    for (final Path release : directories) {
      assertEquals(CorpusFiles.sums(release), CorpusFiles.actualSums(release), release::toString);
    }
  }
}
