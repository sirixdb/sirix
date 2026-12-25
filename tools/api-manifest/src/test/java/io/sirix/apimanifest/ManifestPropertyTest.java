package io.sirix.apimanifest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

/**
 * The inventory of random classes against a plain model: a sorted map from member to declaration.
 */
@Verifies("JAPI-115")
final class ManifestPropertyTest {

  /** A method of the model. */
  record Member(String visibility, String result, String name, List<String> parameters) {

    String key() {
      return name + parameters.toString().replace('[', '(').replace(']', ')');
    }

    String source() {
      final StringBuilder source =
          new StringBuilder(visibility).append(' ').append(result).append(' ').append(name).append('(');
      for (int i = 0; i < parameters.size(); i++) {
        source.append(i == 0
            ? ""
            : ", ").append(parameters.get(i)).append(" p").append(i);
      }
      return source.append(") { throw null; }\n").toString();
    }

    String line() {
      return "[internal] " + visibility + ' ' + result + ' ' + key() + ';';
    }

    boolean isApi() {
      return visibility.equals("public") || visibility.equals("protected");
    }
  }

  @Provide
  Arbitrary<List<Member>> members() {
    final Arbitrary<Member> member = Combinators.combine(Arbitraries.of("public", "protected", "", "private"),
        Arbitraries.of("int", "String", "long"), Arbitraries.of("a", "b", "ab", "B"),
        Arbitraries.of("int", "String", "long").list().ofMaxSize(2)).as(Member::new);
    return member.list().uniqueElements(Member::key).ofMaxSize(8);
  }

  private static Map<String, String> model(final List<Member> members) {
    final Map<String, String> model = new TreeMap<>();
    members.stream().filter(Member::isApi).forEach(member -> model.put(member.key(), member.line()));
    return model;
  }

  private static String manifest(final List<Member> members) throws IOException {
    final StringBuilder source = new StringBuilder("package p; public class T { private T() {}\n");
    members.forEach(member -> source.append(member.source()));
    final Path directory = Files.createTempDirectory("api-manifest");
    try {
      return Fixture.manifest(Fixture.classes(directory, source.append('}').toString()),
          Fixture.tiers("type p.T internal"));
    } finally {
      Fixture.delete(directory);
    }
  }

  @Property(tries = 100)
  @Label("JAPI-115: exactly the public and protected members are listed, whatever their order in the source")
  void listsTheModel(@ForAll("members") final List<Member> members, @ForAll final Random random) throws IOException {
    final List<String> expected = new ArrayList<>(List.of("[internal] public class T"));
    expected.addAll(model(members).values());
    final String manifest = manifest(members);
    assertEquals(expected, Fixture.section(manifest, "p.T"));

    final List<Member> shuffled = new ArrayList<>(members);
    Collections.shuffle(shuffled, random);
    assertEquals(manifest, manifest(shuffled));
  }

  @Property(tries = 100)
  @Label("JAPI-115: a comparison names exactly the members in which two versions differ")
  void namesTheDifference(@ForAll("members") final List<Member> before, @ForAll("members") final List<Member> after)
      throws IOException {
    final List<String> named =
        Manifest.differences(Manifest.merge(Fixture.emptyManifest(), manifest(before)), manifest(after))
                .stream()
                .map(line -> line.replaceFirst("^p\\.T: [a-z ]+: ", ""))
                .toList();

    final List<String> expected = new ArrayList<>(model(before).values());
    expected.removeAll(model(after).values());
    final List<String> added = new ArrayList<>(model(after).values());
    added.removeAll(model(before).values());
    expected.addAll(added);
    // A changed member is one line that holds both declarations.
    assertEquals(expected.stream().sorted().toList(),
        named.stream().flatMap(line -> List.of(line.split(" {2}-> {2}")).stream()).sorted().toList());
  }
}
