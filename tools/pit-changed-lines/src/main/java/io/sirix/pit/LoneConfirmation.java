package io.sirix.pit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.pitest.mutationtest.ClassMutationResults;
import org.pitest.mutationtest.DetectionStatus;
import org.pitest.mutationtest.MutationResult;
import org.pitest.mutationtest.build.MutationAnalysisUnit;
import org.pitest.mutationtest.build.MutationTestUnit;
import org.pitest.mutationtest.build.WorkerFactory;
import org.pitest.mutationtest.engine.MutationDetails;
import org.pitest.mutationtest.engine.MutationIdentifier;
import org.pitest.util.Log;

/**
 * Runs the mutant of every deciding result once more, alone in a fresh test JVM (CONV-208).
 *
 * <p>
 * PIT runs the mutants of a class one after another in one JVM, so what a test left there under one
 * mutant can decide the result of the next. A survivor without a disposition entry and a killed
 * mutant with an {@code equivalent} entry decide the colour of the check; each of them gets a unit
 * of its own here. PIT starts one JVM per unit, and the tests that cover the mutant are known from
 * the first run, so no coverage is collected again.
 *
 * <p>
 * The entries come from the file named by {@value #ENTRIES_PROPERTY}, one a line: the kind, then
 * the fields of {@link #identity}, separated by tabs. The second results go to {@value #FILE}
 * beside it. Without the property nothing is confirmed. Which result counts is the reporter's
 * decision: it knows from the same entries which mutants must have a second result, and fails the
 * run without one.
 */
final class LoneConfirmation {

  /** System property of PIT's controlling JVM: the disposition entries the lane wrote. */
  static final String ENTRIES_PROPERTY = "sirix.pit.entries";

  /** The file of the second results, resolved beside the entries. */
  static final String FILE = "confirmations.xml";

  private final Map<String, String> kinds;

  private final Path file;

  private final List<MutationDetails> deciding = new ArrayList<>();

  private LoneConfirmation(final Map<String, String> kinds, final Path file) {
    this.kinds = kinds;
    this.file = file;
  }

  /** The confirmation this JVM was asked for, or null when it was asked for none. */
  static @Nullable LoneConfirmation requested() {
    final String entries = System.getProperty(ENTRIES_PROPERTY);
    if (entries == null) {
      return null;
    }
    final Path path = Path.of(entries);
    final Map<String, String> kinds = new HashMap<>();
    try {
      for (final String line : Files.readAllLines(path)) {
        final int end = line.indexOf('\t');
        if (end < 0) {
          throw new IllegalStateException("malformed disposition entry in " + path + ": " + line);
        }
        kinds.put(line.substring(end + 1), line.substring(0, end));
      }
    } catch (final IOException error) {
      throw new UncheckedIOException("cannot read the disposition entries " + path, error);
    }
    return new LoneConfirmation(kinds, path.resolveSibling(FILE));
  }

  /** Notes the mutants of these first results that have to run alone. */
  void note(final ClassMutationResults results) {
    for (final MutationResult result : results.getMutations()) {
      final String kind = kinds.get(identity(result.getDetails()));
      if (result.getStatus() == DetectionStatus.SURVIVED && kind == null
          || result.getStatus() == DetectionStatus.KILLED && "equivalent".equals(kind)) {
        deciding.add(result.getDetails());
      }
    }
  }

  /** One unit, and so one JVM, for each noted mutant; they start their JVMs as {@code units} did. */
  List<MutationAnalysisUnit> units(final List<MutationAnalysisUnit> units) {
    if (deciding.isEmpty()) {
      return List.of();
    }
    Log.getLogger().info("Confirming " + deciding.size() + " deciding result(s) alone");
    final WorkerFactory workers = workersOf(units);
    final List<MutationAnalysisUnit> alone = new ArrayList<>(deciding.size());
    for (final MutationDetails mutant : deciding) {
      alone.add(new MutationTestUnit(List.of(mutant), workers));
    }
    return alone;
  }

  /** Appends second results at once, so a run that is stopped keeps those it has. */
  void record(final ClassMutationResults results) {
    final StringBuilder records = new StringBuilder(512);
    for (final MutationResult result : results.getMutations()) {
      records.append(StreamingResultListener.render(result)).append('\n');
    }
    try {
      Files.writeString(file, records, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    } catch (final IOException error) {
      throw new UncheckedIOException("cannot append to " + file, error);
    }
  }

  /** The identity of CONV-201 as the reporter writes it. */
  private static String identity(final MutationDetails mutant) {
    final MutationIdentifier id = mutant.getId();
    return String.join("\t", id.getLocation().getClassName().asJavaName(), id.getLocation().getMethodName(),
        id.getLocation().getMethodDesc(), id.getMutator(),
        id.getIndexes().stream().map(String::valueOf).collect(Collectors.joining(" ")), mutant.getDescription());
  }

  /** PIT keeps what starts a test JVM in its units and offers it nowhere else. */
  private static WorkerFactory workersOf(final List<MutationAnalysisUnit> units) {
    for (final MutationAnalysisUnit unit : units) {
      if (unit instanceof MutationTestUnit) {
        try {
          final Field workers = MutationTestUnit.class.getDeclaredField("workerFactory");
          workers.setAccessible(true);
          return (WorkerFactory) workers.get(unit);
        } catch (final ReflectiveOperationException error) {
          throw new IllegalStateException("The mutation lane cannot start a test JVM of this PIT release", error);
        }
      }
    }
    throw new IllegalStateException("No analysis unit of this run can start a test JVM");
  }
}
