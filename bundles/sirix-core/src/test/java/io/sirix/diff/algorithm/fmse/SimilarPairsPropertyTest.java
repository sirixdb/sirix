package io.sirix.diff.algorithm.fmse;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-309, clause 3: texts are matched by the words they have in common, the most similar ones
 * first. The model compares every text with every other one.
 */
@Verifies("JAPI-309")
final class SimilarPairsPropertyTest {

  private static final List<String> WORDS =
      List.of("the", "court", "may", "fee", "duty", "act", "person", "1", "2", "30", "law");

  /** Positions of a stored and a new text in their lists. */
  private record Pair(int stored, int imported) {
  }

  /** A pair with the weight of the common words, doubled, and of all words. */
  private record Candidate(Pair pair, int common, int total) {
    private boolean isAtLeast(final int percent) {
      return total > 0 && 100L * common >= (long) percent * total;
    }
  }

  @Property(tries = 200)
  void pairsAreThoseOfAComparisonOfAllTexts(@ForAll final long seed) throws IOException {
    final Random random = new Random(seed);
    // As many stored texts as are looked at for one new text, so the choice of candidates is no matter.
    final List<String> stored = texts(random, 1 + random.nextInt(4));
    final List<String> imported = texts(random, 1 + random.nextInt(12));
    final Set<Pair> forbidden = new HashSet<>();
    for (int i = random.nextInt(4); i > 0; i--) {
      forbidden.add(new Pair(random.nextInt(stored.size()), random.nextInt(imported.size())));
    }

    for (final int percent : new int[] {30, 50}) {
      assertEquals(model(stored, imported, forbidden, percent), find(stored, imported, forbidden, percent));
    }
  }

  @Property(tries = 160)
  void theBestSinglePartnerAmongRepeatedWordTextsMatchesTheExhaustiveOracle(@ForAll final long seed)
      throws IOException {
    final Random random = new Random(seed);
    final List<String> stored = texts(random, 1 + random.nextInt(40));
    final List<String> imported = texts(random, 1);

    assertEquals(model(stored, imported, Set.of(), 0), find(stored, imported, Set.of(), 0));
  }

  @Property(tries = 30)
  void longNearlyTiedTextsFollowTheExactFractionOracle(@ForAll final long seed) throws IOException {
    final Random random = new Random(seed);
    final int courts = 800 + random.nextInt(1_000);
    final int persons = 800 + random.nextInt(1_000);
    final String target = "court ".repeat(courts) + "person ".repeat(persons - 1) + "person";
    final String removed = "court ".repeat(courts) + "person ".repeat(persons - 2) + "person";
    final String added = target + " duty";
    final List<String> stored = random.nextBoolean()
        ? List.of(removed, added)
        : List.of(added, removed);
    final List<String> imported = List.of(target);

    assertEquals(model(stored, imported, Set.of(), 50), find(stored, imported, Set.of(), 50));
  }

  /** Three of ten words, and one word less. */
  @Example
  void theThresholdIsPartOfTheSimilarTexts() throws IOException {
    final List<String> stored = List.of("a b c d e f g h i j");

    assertEquals(List.of(new Pair(0, 0)), find(stored, List.of("a b c q r s t u v w"), Set.of(), 30));
    assertEquals(List.of(), find(stored, List.of("a b p q r s t u v w"), Set.of(), 30));
    assertEquals(List.of(new Pair(0, 0)), find(stored, List.of("a b c d e s t u v w"), Set.of(), 50));
  }

  /** The words that every text has propose nothing, the one that few have finds the partner. */
  @Example
  void aRareWordFindsItsTextAmongManyWithTheSameCommonWords() throws IOException {
    final List<String> stored = IntStream.range(0, 300).mapToObj(i -> "the court may act " + word(i)).toList();
    final List<String> imported = new ArrayList<>(stored);
    Collections.shuffle(imported, new Random(5));
    imported.replaceAll(text -> text.replace("may", "must"));

    final List<Pair> expected =
        IntStream.range(0, imported.size())
                 .mapToObj(i -> new Pair(stored.indexOf(imported.get(i).replace("must", "may")), i))
                 .toList();
    assertEquals(expected, find(stored, imported, Set.of(), 50));
  }

  /**
   * Texts of common words only: the least common of them proposes the candidates, whichever word it
   * is.
   */
  @Example
  void theLeastCommonWordFindsATextWhenAllWordsAreCommon() throws IOException {
    final List<String> words = List.of("court", "person", "duty", "clerk", "judge", "fee", "noon", "book");
    for (final String rare : words) {
      final List<String> stored = new ArrayList<>(Collections.nCopies(200, "the court may act"));
      stored.addAll(Collections.nCopies(80, "the " + rare + "s may pay"));

      // The first text with the rare word, although the first ones with "the" and "may" stand before it.
      assertEquals(List.of(new Pair(200, 0)), find(stored, List.of("the " + rare + "s may pay less"), Set.of(), 50));
    }
  }

  @Example
  void aTextOfOneWordThatAllHaveFindsAPartner() throws IOException {
    assertEquals(List.of(new Pair(0, 0)), find(Collections.nCopies(100, "yes"), List.of("yes sir"), Set.of(), 50));
  }

  @Example
  void theCommonWordFallbackCountsRepeatedOccurrences() throws IOException {
    final List<String> stored = new ArrayList<>(Collections.nCopies(100, "court duty"));
    stored.set(1, "court court");

    assertEquals(List.of(new Pair(1, 0)), find(stored, List.of("court court"), Set.of(), 50));
  }

  /** A word of 64 texts still proposes all of them, also when a rarer word proposes another text. */
  @Example
  void aWordOfSixtyFourTextsStillFindsTheMostSimilarOne() throws IOException {
    final List<String> stored = new ArrayList<>();
    for (final String common : List.of("duty", "fee", "court")) {
      IntStream.range(0, 63).forEach(i -> stored.add(common + " " + word(i) + common));
    }
    stored.add("duty fee court");
    stored.add("zebra crossing near a school");

    assertEquals(List.of(new Pair(189, 0)), find(stored, List.of("duty fee court zebra"), Set.of(), 50));
  }

  /** JAPI-309: actual equal shares use document order even with a common-word proposal. */
  @Example
  void equalSimilarityUsesDocumentOrderWhenOnlyOneCommonWordProposes() throws IOException {
    // Both eligible texts have Dice similarity 2/3 to "court duty". Only "court" proposes,
    // since both words occur in more than 64 texts, and court occurs in fewer of them.
    final List<String> stored = new ArrayList<>(List.of("court duty court duty", "court"));
    stored.addAll(Collections.nCopies(65, "court duty"));
    stored.addAll(Collections.nCopies(2, "duty"));
    final Set<Pair> forbidden =
        IntStream.range(2, stored.size()).mapToObj(index -> new Pair(index, 0)).collect(Collectors.toSet());
    assertEquals(List.of(new Pair(0, 0)), find(stored, List.of("court duty"), forbidden, 50));
  }

  /** Equal ones are paired in document order, and better ones that come late are not missed. */
  @Example
  void amongEqualOnesTheOrderOfTheDocumentDecides() throws IOException {
    for (final String word : List.of("fee", "court", "person", "clerk", "judge", "noon", "book", "tax")) {
      final List<String> stored = List.of("duty one", "duty two", "duty three", "duty four", "duty five",
          "duty " + word + " six", "duty " + word + " seven");

      assertEquals(IntStream.range(0, 4).mapToObj(i -> new Pair(i, i)).toList(),
          find(stored.subList(0, 5), Collections.nCopies(4, "duty"), Set.of(), 50), word);
      assertEquals(List.of(new Pair(5, 0), new Pair(6, 1), new Pair(0, 2), new Pair(1, 3)),
          find(stored, Collections.nCopies(4, "duty " + word), Set.of(), 50), word);
    }
  }

  /** Half of the words in a longer text are as similar as all of those in a text half as long. */
  @Example
  void amongEquallySimilarOnesOfOtherLengthTheOrderOfTheDocumentDecides() throws IOException {
    final String half = "fee court";
    final String twice = "fee court judge clerk noon book tax person";

    for (final List<String> stored : List.of(List.of(half, twice), List.of(twice, half))) {
      assertEquals(List.of(new Pair(0, 0)), find(stored, List.of("fee court judge clerk"), Set.of(), 40));
    }
  }

  /** The first 4,096 words are the same, twice as many behind them are not. */
  @Example
  void theFirstWordsOfALongTextDecide() throws IOException {
    final String first = words(0, 4096);

    assertEquals(List.of(new Pair(0, 0)),
        find(List.of(first + " " + words(5000, 8192)), List.of(first + " " + words(20_000, 8192)), Set.of(), 50));
  }

  /** The paragraph and its first text are read, and what follows only if words are missing. */
  @Example
  void nothingIsReadBehindTheWordsThatDecide() throws IOException {
    assertEquals(List.of(2, 3), nodesReadForTheirWords("<l><p>" + words(0, 4096) + "<b>more</b></p></l>"));
    assertEquals(List.of(2, 3, 4, 5), nodesReadForTheirWords("<l><p>" + words(0, 4095) + "<b>more</b></p></l>"));
  }

  private static String words(final int from, final int count) {
    return IntStream.range(from, from + count)
                    .mapToObj(SimilarPairsPropertyTest::word)
                    .collect(Collectors.joining(" "));
  }

  /** The nodes, in the order of the document, that are read when its first paragraph is compared. */
  private static List<Integer> nodesReadForTheirWords(final String document) throws IOException {
    final Path directory = Files.createTempDirectory("similar-pairs").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("stored").build());
      try (final XmlResourceSession session = database.beginResourceSession("stored");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        new XmlShredder.Builder(writer, XmlShredder.createStringReader(document),
            InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
        writer.moveToDocumentRoot();
        final RecordingContent content = new RecordingContent(new XmlNodeContent(writer, null));
        final TreeSnapshot recorded = TreeSnapshot.of(writer, content);
        final TreeSnapshot other = TreeSnapshot.of(writer, new XmlNodeContent(writer, null));
        new SimilarPairs(recorded, other, (oldNode, newNode) -> true, (oldNode, newNode) -> {
        }).find(IntArrayList.of(2), IntArrayList.of(2), 0.5);
        return IntStream.range(0, recorded.size())
                        .filter(node -> content.read.contains(recorded.key(node)))
                        .boxed()
                        .toList();
      }
    } finally {
      Databases.removeDatabase(directory);
      Files.deleteIfExists(directory.getParent());
    }
  }

  /** Notes the nodes whose words are asked for. */
  private static final class RecordingContent implements NodeContent {

    private final NodeContent content;

    private final Set<Long> read = new HashSet<>();

    private RecordingContent(final NodeContent content) {
      this.content = content;
    }

    @Override
    public void read() {
      content.read();
    }

    @Override
    public long label() {
      return content.label();
    }

    @Override
    public long content() {
      return content.content();
    }

    @Override
    public int letters() {
      return content.letters();
    }

    @Override
    public long id() {
      return content.id();
    }

    @Override
    public void words(final long key, final IntArrayList words) {
      read.add(key);
      content.words(key, words);
    }
  }

  /** Of many texts with a word in common the most similar one is taken, wherever it stands. */
  @Example
  void theMostSimilarOfManyCandidatesWins() throws IOException {
    for (int position = 0; position < 12; position++) {
      final List<String> stored = new ArrayList<>(Collections.nCopies(12, "duty of a judge in time"));
      stored.set(position, "duty of a clerk in time");

      assertEquals(List.of(new Pair(position, 0)), find(stored, List.of("duty of a clerk in time now"), Set.of(), 50),
          "position " + position);
    }
  }

  private static String word(final int number) {
    return "w" + Integer.toString(number, 26)
                        .chars()
                        .mapToObj(c -> Character.toString(c < 'a'
                            ? c - '0' + 'A'
                            : c))
                        .collect(Collectors.joining());
  }

  private static List<String> texts(final Random random, final int count) {
    return IntStream.range(0, count)
                    .mapToObj(i -> random.ints(1 + random.nextInt(8), 0, WORDS.size())
                                         .mapToObj(WORDS::get)
                                         .collect(Collectors.joining(" ")))
                    .toList();
  }

  private static List<Pair> model(final List<String> stored, final List<String> imported, final Set<Pair> forbidden,
      final int percent) {
    final List<Candidate> candidates = new ArrayList<>();
    for (int i = 0; i < imported.size(); i++) {
      for (int j = 0; j < stored.size(); j++) {
        final Candidate candidate = compare(stored.get(j), imported.get(i), new Pair(j, i));
        if (candidate.common() > 0 && candidate.isAtLeast(percent) && !forbidden.contains(candidate.pair())) {
          candidates.add(candidate);
        }
      }
    }
    candidates.sort((left, right) -> {
      final int similarity = Long.compare((long) right.common() * left.total(), (long) left.common() * right.total());
      if (similarity != 0) {
        return similarity;
      }
      final int importedPosition = Integer.compare(left.pair().imported(), right.pair().imported());
      return importedPosition != 0
          ? importedPosition
          : Integer.compare(left.pair().stored(), right.pair().stored());
    });
    final List<Pair> pairs = new ArrayList<>();
    for (final Candidate candidate : candidates) {
      if (pairs.stream().noneMatch(pair -> shareANode(pair, candidate.pair()))) {
        pairs.add(candidate.pair());
      }
    }
    pairs.sort(Comparator.comparingInt(Pair::imported));
    return pairs;
  }

  private static boolean shareANode(final Pair one, final Pair other) {
    return one.stored() == other.stored() || one.imported() == other.imported();
  }

  /** A word with a letter counts as much as four numbers. */
  private static Candidate compare(final String stored, final String imported, final Pair pair) {
    final List<String> left = new ArrayList<>(List.of(stored.split(" ")));
    int common = 0;
    int total = left.stream().mapToInt(SimilarPairsPropertyTest::weight).sum();
    for (final String word : imported.split(" ")) {
      total += weight(word);
      if (left.remove(word)) {
        common += 2 * weight(word);
      }
    }
    return new Candidate(pair, common, total);
  }

  private static int weight(final String word) {
    return Character.isDigit(word.charAt(0))
        ? 1
        : 4;
  }

  private static List<Pair> find(final List<String> stored, final List<String> imported, final Set<Pair> forbidden,
      final int percent) throws IOException {
    final Path directory = Files.createTempDirectory("similar-pairs").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      for (final List<String> texts : List.of(stored, imported)) {
        final String resource = texts == stored
            ? "stored"
            : "imported";
        database.createResource(ResourceConfiguration.newBuilder(resource).build());
        try (final XmlResourceSession session = database.beginResourceSession(resource);
            final XmlNodeTrx writer = session.beginNodeTrx()) {
          final String document =
              texts.stream().map(text -> "<p>" + text + "</p>").collect(Collectors.joining("", "<l>", "</l>"));
          new XmlShredder.Builder(writer, XmlShredder.createStringReader(document),
              InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
        }
      }
      try (final XmlResourceSession oldSession = database.beginResourceSession("stored");
          final XmlResourceSession newSession = database.beginResourceSession("imported");
          final XmlNodeReadOnlyTrx oldReader = oldSession.beginNodeReadOnlyTrx();
          final XmlNodeReadOnlyTrx newReader = newSession.beginNodeReadOnlyTrx()) {
        final Set<Integer> oldTaken = new HashSet<>();
        final List<Pair> pairs = new ArrayList<>();
        // The root, the list, and for each text its paragraph and itself.
        new SimilarPairs(TreeSnapshot.of(oldReader, new XmlNodeContent(oldReader, null)),
            TreeSnapshot.of(newReader, new XmlNodeContent(newReader, null)), (oldNode, newNode) -> {
              final Pair pair = new Pair((oldNode - 3) / 2, (newNode - 3) / 2);
              return !oldTaken.contains(oldNode) && !forbidden.contains(pair)
                  && pairs.stream().noneMatch(taken -> taken.imported() == pair.imported());
            }, (oldNode, newNode) -> {
              oldTaken.add(oldNode);
              pairs.add(new Pair((oldNode - 3) / 2, (newNode - 3) / 2));
            }).find(positions(stored), positions(imported), percent / 100.0);
        pairs.sort(Comparator.comparingInt(Pair::imported));
        return pairs;
      }
    } finally {
      Databases.removeDatabase(directory);
      Files.deleteIfExists(directory.getParent());
    }
  }

  private static IntArrayList positions(final List<String> texts) {
    final IntArrayList positions = new IntArrayList();
    for (int i = 0; i < texts.size(); i++) {
      positions.add(3 + 2 * i);
    }
    return positions;
  }
}
