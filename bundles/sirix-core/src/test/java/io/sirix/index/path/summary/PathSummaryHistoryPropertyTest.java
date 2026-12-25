package io.sirix.index.path.summary;

import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.index.path.summary.PathSummaryEditScriptPropertyTest.Op;
import io.sirix.index.path.summary.PathSummaryEditScriptPropertyTest.Step;
import io.sirix.index.path.summary.PathSummaryHistory.Setting;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.RandomGenerator;
import net.jqwik.api.Tuple;

import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * TXN-911 for every revision of a random history ({@link PathSummaryHistory}), for XML and JSON.
 *
 * <p>
 * The seeds are fixed, so a run is repeatable. Most names of the histories are {@code "Aa"} and
 * {@code "BB"}, which share a hash code: only then can a name take the dictionary key of another.
 * {@code truncateTo} is no step. An XML writer flushes by itself in some histories but does not
 * commit by itself: such a commit can still split a removal that merges the texts around it
 * (TXN-309).
 *
 * <p>
 * {@code -Dsirix.pathSummaryHistory.histories} runs that many histories per document model behind
 * the property's own, {@code -Dsirix.pathSummaryHistory.seed} starts them elsewhere and
 * {@code -Dsirix.pathSummaryHistory.maxSteps} lengthens all.
 */
@Verifies("TXN-911")
class PathSummaryHistoryPropertyTest {

  private static final int HISTORIES = Integer.getInteger("sirix.pathSummaryHistory.histories", 50);

  private static final long FIRST_SEED = Long.getLong("sirix.pathSummaryHistory.seed", 1L);

  private static final int MAX_STEPS = Integer.getInteger("sirix.pathSummaryHistory.maxSteps", 24);

  @Property(tries = 100, seed = "911")
  void everyRevisionOfAnXmlHistoryKeepsItsPathSummary(@ForAll("xmlSettings") final Setting setting,
      @ForAll("xmlDocuments") final String document, @ForAll("steps") final List<Step> steps) {
    PathSummaryHistory.runXml(setting, document, steps);
  }

  @Property(tries = 100, seed = "911")
  void everyRevisionOfAJsonHistoryKeepsItsPathSummary(@ForAll("jsonSettings") final Setting setting,
      @ForAll("jsonDocuments") final String document, @ForAll("steps") final List<Step> steps) {
    PathSummaryHistory.runJson(setting, document, steps);
  }

  /** More histories, without shrinking: the message of a failure names the seed. */
  @Property(tries = 1, seed = "911")
  void manyXmlHistories() {
    final RandomGenerator<String> documents = xmlDocuments().generator(HISTORIES);
    run(xmlSettings(),
        (setting, random, steps) -> PathSummaryHistory.runXml(setting, documents.next(random).value(), steps));
  }

  /** The JSON twin of {@link #manyXmlHistories}. */
  @Property(tries = 1, seed = "911")
  void manyJsonHistories() {
    final RandomGenerator<String> documents = jsonDocuments().generator(HISTORIES);
    run(jsonSettings(),
        (setting, random, steps) -> PathSummaryHistory.runJson(setting, documents.next(random).value(), steps));
  }

  private interface History {
    void run(Setting setting, Random random, List<Step> steps);
  }

  private void run(final Arbitrary<Setting> settingsOfModel, final History history) {
    final RandomGenerator<Setting> settings = settingsOfModel.generator(HISTORIES);
    final RandomGenerator<List<Step>> steps = steps().generator(HISTORIES);
    for (long seed = FIRST_SEED; seed < FIRST_SEED + HISTORIES; seed++) {
      final Random random = new Random(seed);
      final Setting setting = settings.next(random).value();
      final List<Step> script = steps.next(random).value();
      assertDoesNotThrow(() -> history.run(setting, random, script), "history with seed " + seed);
    }
  }

  @Provide
  Arbitrary<Setting> xmlSettings() {
    return settings(Arbitraries.just(AfterCommitState.KEEP_OPEN_ASYNC_FLUSH));
  }

  @Provide
  Arbitrary<Setting> jsonSettings() {
    return settings(Arbitraries.of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH,
        AfterCommitState.KEEP_OPEN_ASYNC_COMMIT));
  }

  private static Arbitrary<Setting> settings(final Arbitrary<AfterCommitState> afterAutoCommit) {
    final Arbitrary<Integer> autoCommit = Arbitraries.frequency(Tuple.of(3, 0), Tuple.of(1, 2), Tuple.of(1, 5));
    final Arbitrary<Boolean> flag = Arbitraries.of(false, true);
    return Combinators.combine(Arbitraries.of(VersioningType.values()), Arbitraries.of(2, 3, 4, 8), flag, flag,
        autoCommit, afterAutoCommit, flag, Arbitraries.frequency(Tuple.of(3, false), Tuple.of(1, true)))
                      .as(Setting::new);
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Integer> position = Arbitraries.integers().between(0, 39);
    final Arbitrary<Op> op = Arbitraries.frequency(Tuple.of(4, Op.INSERT), Tuple.of(4, Op.RENAME), Tuple.of(2, Op.MOVE),
        Tuple.of(3, Op.REMOVE), Tuple.of(2, Op.COPY), Tuple.of(2, Op.REPLACE), Tuple.of(1, Op.UPDATE),
        Tuple.of(4, Op.COMMIT), Tuple.of(1, Op.REVERT), Tuple.of(1, Op.ROLLBACK), Tuple.of(1, Op.REOPEN));
    // The names of the two models are picked by value % 5, and the last two of each share a hash code.
    final Arbitrary<Integer> value =
        Combinators.combine(Arbitraries.integers().between(0, 5), Arbitraries.of(3, 4, 3, 4, 3, 4, 0, 1, 2))
                   .as((quotient, name) -> 5 * quotient + name);
    return Combinators.combine(op, position, position, Arbitraries.integers().between(0, 2), value)
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(MAX_STEPS);
  }

  @Provide
  Arbitrary<String> xmlDocuments() {
    return Arbitraries.of("<r><Aa/></r>", "<r><Aa/><BB/></r>", "<r><Aa><BB/></Aa><Aa><BB/><BB/></Aa></r>",
        "<r><a Aa='1'><?p v?><BB BB='1'>t</BB></a><a><Aa x='2'/></a></r>",
        "<r xmlns:n0='urn:n0'><n0:a><b/></n0:a><a><b/></a></r>");
  }

  @Provide
  Arbitrary<String> jsonDocuments() {
    return Arbitraries.of("{}", "[{\"Aa\":1},{\"BB\":2}]", "[{\"Aa\":{\"BB\":1}},{\"Aa\":{\"BB\":[]}}]",
        "{\"k0\":{\"Aa\":{\"k2\":1}},\"BB\":[{\"Aa\":true},{\"Aa\":null}],\"k2\":\"s\"}", "[[1],[[2]],{\"Aa\":[[3]]}]");
  }
}
