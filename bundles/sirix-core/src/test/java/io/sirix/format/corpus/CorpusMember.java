package io.sirix.format.corpus;

import java.nio.file.Path;
import java.util.List;
import io.sirix.index.IndexDef;
import java.util.Objects;
import java.util.Set;

/**
 * One store of the frozen corpus (FMT-208).
 *
 * @param name the directory and archive name, stable once the corpus is frozen
 * @param profile the process properties the store is written under
 * @param variations why bytes of this store may differ between two runs of the generator; empty
 *        when every page byte is reproducible
 * @param script writes the store
 */
record CorpusMember(String name, CorpusProfile profile, Set<CorpusVariation> variations, Script script) {

  /** Writes one database into an empty directory through the public write interface. */
  @FunctionalInterface
  interface Script {
    /**
     * @param member the directory of the member; the database goes to {@code store} below it
     */
    void write(Path member) throws Exception;
  }

  CorpusMember {
    Objects.requireNonNull(name);
    Objects.requireNonNull(profile);
    Objects.requireNonNull(script);
    if (!name.matches("[a-z0-9]+(-[a-z0-9]+)*")) {
      throw new IllegalArgumentException("Not a portable member name: " + name);
    }
    variations = Set.copyOf(variations);
  }

  List<IndexDef> explicitIndexes() {
    return name.equals("json-vector-index")
        ? CorpusMembers.vectorDefinitions()
        : List.of();
  }

  /** Whether two runs must write the same page bytes, on every platform. */
  boolean reproducible() {
    return variations.isEmpty();
  }
}
