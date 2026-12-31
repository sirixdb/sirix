/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * The steps of a path expression in the order in which they are taken (QRY-940). A step is a member
 * name, all elements of an array or one position of it. In a stored document each step leads from a
 * node to one of its children, because a member and its value are one node.
 */
public final class JsonSteps {

  /** The position that stands for all elements. */
  public static final int ALL = Integer.MIN_VALUE;

  private final @Nullable QNm[] names;
  private final int[] positions;

  private JsonSteps(final @Nullable QNm[] names, final int[] positions) {
    this.names = names;
    this.positions = positions;
  }

  /** @return the number of steps */
  public int size() {
    return names.length;
  }

  /** @return whether step {@code step} selects a member, else it selects elements */
  public boolean isName(final int step) {
    return names[step] != null;
  }

  /** @return whether a step selects a member */
  public boolean hasName() {
    for (final QNm name : names) {
      if (name != null) {
        return true;
      }
    }
    return false;
  }

  /** @return the member that step {@code step} selects */
  public QNm name(final int step) {
    return requireNonNull(names[step], "The step selects elements.");
  }

  /**
   * @return the position that step {@code step} selects, or {@link #ALL}; {@link #ALL} for a name too
   */
  public int position(final int step) {
    return positions[step];
  }

  /** @return whether a step up to {@code end}, exclusively, selects one position */
  public boolean hasPosition(final int end) {
    return firstPosition(end) < end;
  }

  /** @return the first step that selects one position, or {@code end} if none before it does */
  public int firstPosition(final int end) {
    for (int step = 0; step < end; step++) {
      if (positions[step] != ALL) {
        return step;
      }
    }
    return end;
  }

  /** @return whether a step selects a position that is counted from the end */
  public boolean hasNegativePosition() {
    for (final int position : positions) {
      if (position < 0 && position != ALL) {
        return true;
      }
    }
    return false;
  }

  /** @return whether a step from {@code from} on selects all elements */
  public boolean selectsAllElements(final int from) {
    for (int step = from; step < names.length; step++) {
      if (names[step] == null && positions[step] == ALL) {
        return true;
      }
    }
    return false;
  }

  /** @return the path class of the nodes that the steps lead to */
  public Path<QNm> path() {
    final var path = new Path<QNm>();
    for (final QNm name : names) {
      if (name == null) {
        path.childArray();
      } else {
        path.childObjectField(name);
      }
    }
    return path;
  }

  /** @return these steps, and then the steps of {@code next} */
  public JsonSteps then(final JsonSteps next) {
    final var steps = new Builder();
    steps.add(this);
    steps.add(next);
    return steps.build();
  }

  @Override
  public boolean equals(final @Nullable Object other) {
    if (!(other instanceof JsonSteps that) || that.size() != size()) {
      return false;
    }
    for (int step = 0; step < names.length; step++) {
      final QNm name = names[step];
      if (positions[step] != that.positions[step] || (name == null
          ? that.names[step] != null
          : !name.equals(that.names[step]))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int hashCode() {
    int hash = 1;
    for (int step = 0; step < names.length; step++) {
      final QNm name = names[step];
      hash = 31 * hash + (name == null
          ? positions[step]
          : name.hashCode());
    }
    return hash;
  }

  /** Collects steps in the order in which they are taken. */
  static final class Builder {
    private final List<@Nullable QNm> names = new ArrayList<>();
    private final List<Integer> positions = new ArrayList<>();

    void addName(final QNm name) {
      names.add(requireNonNull(name));
      positions.add(ALL);
    }

    void addPosition(final int position) {
      names.add(null);
      positions.add(position);
    }

    void add(final JsonSteps steps) {
      for (int step = 0; step < steps.size(); step++) {
        names.add(steps.names[step]);
        positions.add(steps.positions[step]);
      }
    }

    JsonSteps build() {
      return new JsonSteps(names.toArray(new QNm[0]), positions.stream().mapToInt(Integer::intValue).toArray());
    }
  }
}
