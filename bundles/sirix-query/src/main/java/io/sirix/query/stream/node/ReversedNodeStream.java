/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.stream.node;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Stream;
import io.sirix.api.Axis;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBNode;
import io.sirix.utils.ToStringHelper;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;

import static java.util.Objects.requireNonNull;

/**
 * The nodes of an axis that goes back, in document order (QRY-954). Only the node keys are held,
 * and the axis is walked when the first node is asked for.
 */
public final class ReversedNodeStream implements Stream<XmlDBNode> {

  /** An axis whose nodes come against document order. */
  private final Axis axis;

  private final XmlDBCollection collection;

  /** The nodes that are not returned yet; the last one is the next. */
  private @Nullable ArrayList<XmlDBNode> nodes;

  /**
   * Constructor.
   *
   * @param axis an axis whose nodes come against document order
   * @param collection {@link XmlDBCollection} the nodes belong to
   */
  public ReversedNodeStream(final Axis axis, final XmlDBCollection collection) {
    this.axis = requireNonNull(axis);
    this.collection = requireNonNull(collection);
  }

  @Override
  public @Nullable XmlDBNode next() throws DocumentException {
    ArrayList<XmlDBNode> held = nodes;
    if (held == null) {
      held = new ArrayList<>();
      final XmlNodeReadOnlyTrx rtx = axis.asXmlNodeReadTrx();
      while (axis.hasNext()) {
        axis.nextLong();
        held.add(new XmlDBNode(rtx, collection));
      }
      nodes = held;
    }
    return held.isEmpty()
        ? null
        : held.removeLast();
  }

  @Override
  public void close() {
    axis.close();
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this).add("axis", axis).toString();
  }
}
