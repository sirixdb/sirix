package io.sirix.apimanifest;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The text a person writes: what it says, and that a wrong line is refused by name. */
final class TiersTest {

  @TempDir
  Path directory;

  private static String refusal(final String... lines) {
    return requireNonNull(assertThrows(IllegalArgumentException.class, () -> Fixture.tiers(lines)).getMessage());
  }

  @Test
  @Verifies("JAPI-115")
  @DisplayName("JAPI-115: tier, reason and note of each type and member are read")
  void content() {
    final Tiers tiers = Fixture.tiers("# comment", "", "package p.q", "  why the tutorial", "type p.T stable",
        "  why  the core ", "  stable a(int, String[]) -- see b -- twice", "  internal b()", "type p.U expert");

    assertEquals(List.of("p.T", "p.U"), List.copyOf(tiers.types().keySet()));
    final Tiers.TypeTier type = requireNonNull(tiers.types().get("p.T"));
    assertEquals(Tier.STABLE, type.tier);
    assertEquals("the core", type.why);
    assertEquals(new Tiers.MemberTier(Tier.STABLE, "see b -- twice", 7), type.members.get("a(int, String[])"));
    assertEquals(new Tiers.MemberTier(Tier.INTERNAL, "", 8), type.members.get("b()"));
    assertEquals(Tier.EXPERT, requireNonNull(tiers.types().get("p.U")).tier);
    assertEquals("the tutorial", tiers.packages().get("p.q"));
  }

  @ParameterizedTest
  @Verifies("JAPI-109")
  @CsvSource({"stable,stable,true", "stable,expert,true", "stable,internal,true", "stable,undecided,true",
      "expert,stable,false", "expert,expert,true", "expert,internal,true", "expert,undecided,true",
      "internal,stable,false", "internal,expert,false", "internal,internal,true", "undecided,stable,false",
      "undecided,internal,false", "undecided,undecided,true"})
  @DisplayName("JAPI-109: a member may be weaker than its type and never stronger")
  void memberTierAgainstTypeTier(final String type, final String member, final boolean allowed) {
    final String[] lines = {"type p.T " + type, member + " a()"};
    if (allowed) {
      final Tiers.TypeTier entry = requireNonNull(Fixture.tiers(lines).types().get("p.T"));
      assertEquals(member, requireNonNull(entry.members.get("a()")).tier().label());
    } else {
      assertEquals("tiers:2: stronger than its type, which is " + type + ": " + member + " a()", refusal(lines));
    }
  }

  @ParameterizedTest
  @Verifies("JAPI-115")
  @ValueSource(strings = {"type", "type p.T", "type p.T public", "stable a()", "why lost", "package", "nonsense a()"})
  @DisplayName("JAPI-115: a malformed line is refused with its number and its text")
  void malformedLine(final String line) {
    assertTrue(refusal("# first", line).startsWith("tiers:2: "), line);
    assertTrue(refusal("# first", line).endsWith(": " + line), line);
  }

  @Test
  @Verifies("JAPI-115")
  @DisplayName("JAPI-115: a repeated line is refused, and all wrong lines are named at once")
  void repeatedLines() {
    assertEquals(
        String.join("\n", "tiers:2: repeated: package p", "tiers:4: repeated: why b",
            "tiers:6: unknown keyword: public a()", "tiers:8: repeated: why d", "tiers:10: repeated: internal a()",
            "tiers:11: repeated: type p.T expert"),
        refusal("package p", "package p", "why a", "why b", "type p.T stable", "public a()", "why c", "why d",
            "stable a()", "internal a()", "type p.T expert"));
  }

  @Test
  @Verifies("JAPI-115")
  @DisplayName("JAPI-115: a line for a type, member or package that does not exist is refused by name")
  void linesWithoutADeclaration() throws IOException {
    final ApiClasses classes = Fixture.classes(directory,
        """
            package p;
            public class T { public void a(int x) {} void hidden() {} static class Hidden { public static class Deep {} } }""",
        "package p; class Private { public static class Nested {} }");
    final String message = requireNonNull(assertThrows(IllegalArgumentException.class,
        () -> ApiInventory.of(classes,
            Fixture.tiers("package p.none", "type p.T stable", "stable a(int)", "stable a(long)", "internal hidden()",
                "type p.Gone stable", "type p.Private stable", "type p.Private.Nested stable", "type p.T.Hidden expert",
                "type p.T.Hidden.Deep expert"))).getMessage());

    assertEquals(List.of("tiers:4: p.T has no public or protected member a(long)",
        "tiers:5: p.T has no public or protected member hidden()",
        "tiers:6: there is no public or protected type p.Gone",
        "tiers:7: there is no public or protected type p.Private",
        "tiers:8: there is no public or protected type p.Private.Nested",
        "tiers:9: there is no public or protected type p.T.Hidden",
        "tiers:10: there is no public or protected type p.T.Hidden.Deep", "package p.none has no class")
                     .stream()
                     .sorted()
                     .toList(),
        message.lines().sorted().toList());
  }
}
