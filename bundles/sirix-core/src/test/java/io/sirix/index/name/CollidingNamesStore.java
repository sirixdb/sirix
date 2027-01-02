/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import io.sirix.access.Databases;
import io.sirix.durability.ModelledHistory;
import io.sirix.durability.Phrases;
import io.sirix.index.name.CollidingNamesHistory.Edit;
import io.sirix.index.name.CollidingNamesHistory.Step;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.List;

/**
 * FMT-504: an XML store whose names have equal hashes, among them 0, which once stood for "no
 * namespace". Each step writes path classes or gives their names up, or returns to an older
 * revision by a revert and by a truncation.
 */
public final class CollidingNamesStore implements ModelledHistory {

  /** How many different steps there are. */
  public static final int STEPS = 8;

  /** Three names with one hash, and one with the hash 0. */
  private static final List<String> LOCALS = List.of("AaAa", "AaBB", "BBAa", "f5a5a608");
  private static final List<String> PREFIXES = List.of("", "AaAa", "AaBB", "f5a5a608");
  private static final List<String> URIS = List.of("", "f5a5a608", "AaBB", "BBAa");

  private final VersioningType versioning;
  private final CollidingNamesHistory history;
  private int step;

  public CollidingNamesStore(final VersioningType versioning, final Path location) {
    this(versioning, new CollidingNamesHistory(location, PREFIXES, URIS, LOCALS), 0);
  }

  private CollidingNamesStore(final VersioningType versioning, final CollidingNamesHistory history, final int step) {
    this.versioning = versioning;
    this.history = history;
    this.step = step;
  }

  /** An element in a namespace whose name has the hash 0, above an element in none. */
  @Override
  public void create() {
    history.create(versioning, new Step(Edit.CHILD, 0, 1, 0));
  }

  @Override
  public String step() {
    switch (step++ % STEPS) {
      case 0 -> {
        history.commit(List.of(new Step(Edit.CHILD, 0, 0, 1), new Step(Edit.ATTRIBUTE, 0, 1, 1),
            new Step(Edit.NAMESPACE, 0, 1, 0)));
        return "names with the hash of another";
      }
      case 1 -> {
        history.commit(List.of(new Step(Edit.SIBLING, 1, 2, 2), new Step(Edit.SIBLING, 1, 3, 3)));
        return "three parts of a name with one hash";
      }
      case 2 -> {
        history.commit(List.of(new Step(Edit.RENAME, 1, 1, 2), new Step(Edit.SIBLING, 1, 0, 1)));
        return "a rename, and a node with the old name";
      }
      case 3 -> {
        history.commit(List.of(new Step(Edit.REMOVE, 1, 0, 0), new Step(Edit.RENAME_ATTRIBUTE, 0, 2, 0)));
        return "the last node with a name is removed";
      }
      case 4 -> {
        history.revertTo(2);
        return "revert to revision 2";
      }
      case 5 -> {
        history.commit(List.of(new Step(Edit.INSTRUCTION, 0, 0, 3), new Step(Edit.CHILD, 1, 0, 2)));
        return "names after a revert";
      }
      case 6 -> {
        history.truncateTo(3);
        return "truncate to revision 3";
      }
      default -> {
        history.commit(List.of(new Step(Edit.CHILD, 0, 2, 3), new Step(Edit.RENAME, 1, 0, 2)));
        return "names after a truncation";
      }
    }
  }

  @Override
  public void revertedElsewhere(final int revision) {
    throw new UnsupportedOperationException("This store has one writer.");
  }

  @Override
  public int newestRevision() {
    return history.newestRevision();
  }

  @Override
  public CollidingNamesStore continuedAt(final Path copy, final int newest) {
    return new CollidingNamesStore(versioning, history.at(copy, newest), step);
  }

  @Override
  public int recoveredRevision(final Path crashed) {
    Databases.clearGlobalCaches();
    return history.at(crashed, 0).storedRevision();
  }

  @Override
  public long everyRevision(final Path store, final int newest, final String what, final boolean recovered) {
    try {
      history.at(store, newest).checkEveryRevision();
    } catch (final AssertionError | RuntimeException e) {
      throw new AssertionError(what + ": " + e.getMessage(), e);
    }
    return newest;
  }

  @Override
  public Phrases.Use valuePageUse() {
    throw new UnsupportedOperationException("This store has no projection.");
  }
}
