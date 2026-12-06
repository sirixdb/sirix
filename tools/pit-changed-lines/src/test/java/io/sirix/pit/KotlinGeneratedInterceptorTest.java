package io.sirix.pit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.pit.fixture.JavaIntrinsicCall;
import io.sirix.pit.fixture.KotlinShapes;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pitest.bytecode.analysis.ClassTree;
import org.pitest.classinfo.ClassName;
import org.pitest.classpath.ClassloaderByteArraySource;
import org.pitest.mutationtest.build.InterceptorParameters;
import org.pitest.mutationtest.build.InterceptorType;
import org.pitest.mutationtest.engine.MutationDetails;
import org.pitest.mutationtest.engine.gregor.GregorMutater;
import org.pitest.mutationtest.engine.gregor.config.Mutator;
import org.pitest.plugin.Feature;
import org.pitest.plugin.FeatureSetting;
import org.pitest.plugin.ToggleStatus;

/**
 * CONV-205's compiler-generated filter against real {@code kotlinc} output and real PIT mutants:
 * the fixture is compiled by the Kotlin release the build pins and mutated by PIT's own engine with
 * the default mutator set the lane uses. Each shape is removed, and each neighbouring source
 * construct is kept.
 */
final class KotlinGeneratedInterceptorTest {

  private static final ClassloaderByteArraySource SOURCE = ClassloaderByteArraySource.fromContext();

  @TempDir
  Path directory;

  @Test
  void removesThePlatformExpressionParameterAssertionAndCastChecks() throws IOException {
    final Outcome outcome = filter(KotlinShapes.class);
    assertEquals(List.of("K1_NULL_CHECK_INTRINSIC"), outcome.removedShapes("platformExpression"));
    assertEquals(List.of("K1_NULL_CHECK_INTRINSIC"), outcome.removedShapes("nonNullParameter"));
    assertEquals(List.of("K1_NULL_CHECK_INTRINSIC"), outcome.removedShapes("notNullAssertion"));
    assertEquals(List.of("K1_NULL_CHECK_INTRINSIC"), outcome.removedShapes("nullableCast"));
    assertTrue(outcome.keptAny("platformExpression"), "the function's own return mutant stays");
  }

  @Test
  void keepsAnExplicitNullCheckAndTheCloseOfUse() throws IOException {
    final Outcome outcome = filter(KotlinShapes.class);
    assertEquals(List.of(), outcome.removedShapes("explicitNullCheck"));
    assertTrue(outcome.keptAny("explicitNullCheck"));
    assertTrue(
        outcome.kept("closesItsReader")
               .stream()
               .anyMatch(mutation -> mutation.getDescription().contains("closeFinally")),
        "the inlined close of use is the program's stated effect and stays in the domain");
  }

  @Test
  void removesAUnitLambdaReturnAndKeepsAnObjectReturn() throws IOException {
    final Outcome outcome = filter(KotlinShapes.class);
    assertEquals(List.of("K4_UNIT_BRIDGE_RETURN"), outcome.removedShapes("unitLambda$lambda"));
    assertEquals(List.of(), outcome.removedShapes("objectLambda$lambda"));
    assertTrue(outcome.kept("objectLambda$lambda")
                      .stream()
                      .anyMatch(mutation -> mutation.getMutator().equals(KotlinGeneratedShape.Mutators.NULL_RETURN)));
  }

  @Test
  void removesTheStateMachineEntryAndSuspensionChecksButNotTheResumptionChecks() throws IOException {
    final Outcome outcome = filter(KotlinShapes.class);
    assertEquals(List.of("K2_STATE_MACHINE_ENTRY", "K3_SUSPENSION_CHECK", "K3_SUSPENSION_CHECK"),
        outcome.removedShapes("awaitsTwice").stream().sorted().toList());
    assertEquals(2,
        outcome.kept("awaitsTwice")
               .stream()
               .filter(mutation -> mutation.getDescription().contains("throwOnFailure"))
               .count(),
        "a throwOnFailure after a resumption propagates the awaited call's failure and stays");
  }

  @Test
  void keepsEveryMutantOfAClassNotCompiledFromKotlin() throws IOException {
    final Outcome outcome = filter(JavaIntrinsicCall.class);
    assertTrue(outcome.removed.isEmpty());
    assertTrue(outcome.kept("checked")
                      .stream()
                      .anyMatch(mutation -> mutation.getDescription().contains("Intrinsics::checkNotNull")));
  }

  @Test
  void censusesEveryRemovedMutantWithItsShape() throws IOException {
    final Outcome outcome = filter(KotlinShapes.class);
    final List<String> records =
        Files.readAllLines(directory.resolve("generated-census.jsonl"), StandardCharsets.UTF_8);
    assertEquals(outcome.removed.size(), records.size());
    // A parameter check precedes the function's first line-number entry, so its line is 0.
    for (final String record : records) {
      assertTrue(record.matches("\\{\"class\":\"io\\.sirix\\.pit\\.fixture\\.KotlinShapes.*"
          + "\"sourceFile\":\"KotlinShapes\\.kt\",\"lineNumber\":[0-9]+,\"shape\":\"K[1-4]_[A-Z_]+\"}"), record);
    }
  }

  @Test
  void runsAsAFilterAfterTheChangedLineRestriction() {
    assertEquals(InterceptorType.FILTER,
        new KotlinGeneratedInterceptor(RestrictionCensus.at(directory.resolve("c.jsonl"))).type());
    assertTrue(InterceptorType.PRE_SCAN_FILTER.ordinal() < InterceptorType.FILTER.ordinal());
  }

  @Test
  void theFeatureNeedsACensusFile() {
    final KotlinGeneratedInterceptorFactory factory = new KotlinGeneratedInterceptorFactory();
    final InterceptorParameters none = new InterceptorParameters(
        new FeatureSetting("KOTLINGENERATED", ToggleStatus.ACTIVATE, Map.of()), null, null, null, null, null, null);
    assertThrows(IllegalArgumentException.class, () -> factory.createInterceptor(none));
    // PIT normalises a feature name, so compare against what it resolves `+KOTLINGENERATED` to.
    assertEquals(Feature.named("KOTLINGENERATED").name(), factory.provides().name());
    assertFalse(factory.provides().params().isEmpty());
  }

  private Outcome filter(final Class<?> type) throws IOException {
    final GregorMutater mutater = new GregorMutater(SOURCE, method -> true, Mutator.newDefaults());
    final List<MutationDetails> mutations = new ArrayList<>();
    for (final String member : classesOf(type)) {
      mutations.addAll(mutater.findMutations(ClassName.fromString(member)));
    }
    final KotlinGeneratedInterceptor interceptor =
        new KotlinGeneratedInterceptor(RestrictionCensus.at(directory.resolve("generated-census.jsonl")));
    final List<MutationDetails> kept = new ArrayList<>();
    for (final String member : classesOf(type)) {
      final Optional<byte[]> bytes = SOURCE.getBytes(member);
      interceptor.begin(ClassTree.fromBytes(bytes.orElseThrow()));
      kept.addAll(interceptor.intercept(
          mutations.stream().filter(mutation -> mutation.getClassName().asJavaName().equals(member)).toList(),
          mutater));
      interceptor.end();
    }
    final List<MutationDetails> removed = new ArrayList<>(mutations);
    removed.removeAll(kept);
    return new Outcome(kept, removed, directory);
  }

  /** The class itself; lambdas compile to methods of it, the state machine to its suspend method. */
  private static List<String> classesOf(final Class<?> type) {
    return List.of(type.getName());
  }

  private record Outcome(List<MutationDetails> keptMutants, List<MutationDetails> removed, Path directory) {

    List<String> removedShapes(final String methodPrefix) throws IOException {
      final List<String> shapes = new ArrayList<>();
      for (final String record : Files.readAllLines(directory.resolve("generated-census.jsonl"),
          StandardCharsets.UTF_8)) {
        if (record.contains("\"method\":\"" + methodPrefix)) {
          shapes.add(record.replaceAll(".*\"shape\":\"([A-Z0-9_]+)\".*", "$1"));
        }
      }
      return shapes;
    }

    Collection<MutationDetails> kept(final String methodPrefix) {
      return keptMutants.stream()
                        .filter(mutation -> mutation.getId().getLocation().getMethodName().startsWith(methodPrefix))
                        .toList();
    }

    boolean keptAny(final String methodPrefix) {
      return !kept(methodPrefix).isEmpty();
    }
  }
}
