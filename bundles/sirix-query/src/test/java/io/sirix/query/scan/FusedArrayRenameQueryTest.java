package io.sirix.query.scan;

import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class FusedArrayRenameQueryTest {
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void renameBothArrayFieldsInOneUpdate(final VersioningType versioning, @TempDir final Path directory)
      throws Exception {
    final var fixture = new QryFixture(directory, "db", versioning, null, true);
    final String resource = "r.jn";
    try {
      fixture.store(resource, "[{\"tags\":[\"a\"]},{\"tags\":[\"b\"]}]");
      fixture.update("for $r in " + fixture.src(resource) + " return rename json $r.tags as \"labels\"");
      assertEquals(2, fixture.mostRecentRevision(resource));
      assertEquals("a,b", fixture.interpreter("string-join(" + fixture.srcAt(resource, 2) + ".labels[], ',')").value());
      assertEquals("a,b", fixture.interpreter("string-join(" + fixture.srcAt(resource, 1) + ".tags[], ',')").value());
    } finally {
      fixture.drop();
    }
  }
}
