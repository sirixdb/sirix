package io.sirix.apimanifest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

/** Random releases and builds against a plain model: a map from method to result type and tier. */
@Verifies("JAPI-110")
final class CompatibilityGatePropertyTest {

  record Method(String result, Tier tier) {
  }

  @Provide
  Arbitrary<Map<String, Method>> methods() {
    final Arbitrary<Method> method = Combinators
                                                .combine(Arbitraries.of("int", "long", "String"),
                                                    Arbitraries.of(Tier.STABLE, Tier.EXPERT, Tier.INTERNAL))
                                                .as(Method::new);
    return Arbitraries.maps(Arbitraries.of("a()", "a(int)", "b()", "b(String)", "c(int, long)"), method);
  }

  private static ApiClasses classes(final Path directory, final Map<String, Method> methods) throws IOException {
    final StringBuilder source = new StringBuilder("package p; public class T { private T() {}\n");
    methods.forEach(
        (key, method) -> source.append("public ")
                               .append(method.result())
                               .append(' ')
                               .append(
                                   key.replace("int", "int x").replace("long", "long y").replace("String", "String z"))
                               .append(" { throw null; }\n"));
    return Fixture.classes(directory, source.append('}').toString());
  }

  private static Tiers tiers(final Map<String, Method> methods) {
    final List<String> lines = new ArrayList<>(List.of("type p.T stable"));
    methods.forEach((key, method) -> lines.add(method.tier().label() + ' ' + key));
    return Fixture.tiers(lines.toArray(String[]::new));
  }

  @Property(tries = 100)
  @Label("JAPI-110: exactly the stable members that are gone, changed or demoted fail")
  void reportsTheModel(@ForAll("methods") final Map<String, Method> frozen,
      @ForAll("methods") final Map<String, Method> now) throws IOException {
    final List<String> expected = new ArrayList<>();
    new TreeMap<>(frozen).forEach((key, method) -> {
      if (method.tier() == Tier.STABLE) {
        final String place = "1.0.0: p.T#" + key + ": ";
        final Method current = now.get(key);
        if (current == null) {
          expected.add(place + "METHOD_REMOVED");
        } else {
          if (!current.result().equals(method.result())) {
            expected.add(place + "METHOD_RETURN_TYPE_CHANGED");
          }
          if (current.tier() != Tier.STABLE) {
            expected.add(place + "no longer listed as stable");
          }
        }
      }
    });

    final Path directory = Files.createTempDirectory("api-gate");
    try {
      final ApiClasses release = classes(directory, frozen);
      final Tiers tiers = tiers(frozen);
      final Path baselines = directory.resolve("baselines");
      ApiBaseline.freeze(baselines, "1.0.0", release, tiers,
          Manifest.merge(Fixture.emptyManifest(), Fixture.manifest(release, tiers)));
      assertEquals(expected, CompatibilityGate.check(baselines, classes(directory, now), tiers(now), List.of()));
    } finally {
      Fixture.delete(directory);
    }
  }
}
