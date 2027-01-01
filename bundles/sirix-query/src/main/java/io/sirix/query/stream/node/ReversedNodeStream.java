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
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.jspecify.annotations.Nullable;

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
  private @Nullable LongArrayList nodeKeys;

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
    LongArrayList keys = nodeKeys;
    if (keys == null) {
      keys = new LongArrayList();
      while (axis.hasNext()) {
        keys.add(axis.nextLong());
      }
      nodeKeys = keys;
    }
    if (keys.isEmpty()) {
      return null;
    }
    final XmlNodeReadOnlyTrx rtx = axis.asXmlNodeReadTrx();
    rtx.moveTo(keys.popLong());
    return new XmlDBNode(rtx, collection);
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
