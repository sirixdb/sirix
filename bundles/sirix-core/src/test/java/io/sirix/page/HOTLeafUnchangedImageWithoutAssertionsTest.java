/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.counts.CountSubprocess;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static io.sirix.page.HOTLeafUnchangedImageWithoutAssertions.ENTRIES;
import static io.sirix.page.HOTLeafUnchangedImageWithoutAssertions.key;
import static io.sirix.page.HOTLeafUnchangedImageWithoutAssertions.lastValue;
import static io.sirix.page.HOTLeafUnchangedImageWithoutAssertions.replacement;
import static io.sirix.page.HOTLeafUnchangedImageWithoutAssertions.value;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-313: with assertions off — the way a user's JVM runs — a commit stores a HOT leaf copy in
 * which nothing changed as an image of all its entries, and every entry of the chain reads back.
 * {@link HOTLeafUnchangedImageTest} covers the other half, what the serializer stops with while
 * assertions are on.
 *
 * <p>
 * Assertions are on in this JVM and {@link PageKind} is initialized long before this test runs, so
 * the fixture runs in one child JVM with {@code -ea -da:io.sirix.page.PageKind}; it refuses to run
 * anywhere else. The image of the copy must hold every entry of the leaf, not the none a sparse
 * fragment of it would hold, and the expected entries below are this test's own model of the
 * fragment merge TXN-313 specifies — the newest fragment owns a key, an older one fills a key the
 * newer ones do not carry, and a tombstone is an entry with an empty value — not a copy of what the
 * fixture computes.
 * </p>
 */
@Verifies("TXN-313")
final class HOTLeafUnchangedImageWithoutAssertionsTest {

  @TempDir
  Path temporaryDirectory;

  @Test
  @DisplayName("a copy nothing changed is stored whole and the whole chain reads back, for every versioning type")
  void everyEntryOfTheChainReadsBackWithoutAssertions() throws IOException, InterruptedException {
    final String output = CountSubprocess.run(temporaryDirectory, HOTLeafUnchangedImageWithoutAssertions.class,
        List.of("-ea", "-da:" + PageKind.class.getName()));

    final List<String> expected = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      expected.add(versioning.name() + ' ' + ENTRIES + ' ' + chainAfterTheFourRevisions());
    }
    assertEquals(String.join("\n", expected), output);
  }

  /**
   * The entries revisions 1 to 4 leave behind: the oldest image, then revision 2's replaced value and
   * tombstone, then nothing (the copy under test), then revision 4's value.
   */
  private static String chainAfterTheFourRevisions() {
    final HexFormat hex = HexFormat.of();
    final StringBuilder model = new StringBuilder();
    for (int id = 0; id < ENTRIES; id++) {
      if (id > 0) {
        model.append(',');
      }
      final byte[] live = switch (id) {
        case 1 -> replacement();
        case 2 -> lastValue();
        case 3 -> new byte[0];
        default -> value(id);
      };
      model.append(hex.formatHex(key(id))).append('=').append(hex.formatHex(live));
    }
    return model.toString();
  }
}
