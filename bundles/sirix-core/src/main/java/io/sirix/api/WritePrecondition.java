package io.sirix.api;

import io.sirix.access.ResourceConfiguration;
import org.jspecify.annotations.Nullable;

import java.io.Serializable;

import static java.util.Objects.requireNonNull;

/**
 * The precondition of a conditional write (JAPI-111, TXN-311): a token naming a resource
 * incarnation and one of its revisions, together with the target that must be unchanged since that
 * revision.
 *
 * <p>
 * The token is the pair a read handed out: the incarnation id of the resource
 * ({@link ResourceConfiguration#getIncarnationId()}) and the revision that was read. It carries no
 * node hash, and a stored node hash never decides a precondition, so a value means the same on a
 * resource with and without hashing.
 * </p>
 *
 * <p>
 * Three target kinds exist, one factory each:
 * </p>
 * <ul>
 * <li>{@link #subtreeUnchanged(long, int, long)} guards an update, a delete or a replace of a node:
 * the node and every record below it, including the attribute and namespace records of every XML
 * element in it.</li>
 * <li>{@link #insertionPointUnchanged(long, int, long, long, InsertionSide)} guards an insert: the
 * position between the anchor and its neighbour on the insertion side.</li>
 * <li>{@link #resourceUnchanged(long, int)} guards a write with no single node target: no revision
 * was committed after the token's.</li>
 * </ul>
 *
 * <p>
 * Instances are immutable and may be shared. {@link NodeTrx#checkPrecondition(WritePrecondition)}
 * evaluates one.
 * </p>
 */
public final class WritePrecondition implements Serializable {

  private static final long serialVersionUID = 1L;

  /** What must be unchanged since the token's revision. */
  public enum TargetKind {
    /** A node and everything below it. */
    SUBTREE,

    /** The position an insert is made at. */
    INSERTION_POINT,

    /** The whole resource. */
    RESOURCE
  }

  /** The side of the anchor an insert is made on. */
  public enum InsertionSide {
    /** Before the first child of the parent; the anchor is the parent. */
    FIRST_CHILD,

    /** After the last child of the parent; the anchor is the parent. */
    LAST_CHILD,

    /** Directly before the anchor, a child of the parent. */
    LEFT_SIBLING,

    /** Directly after the anchor, a child of the parent. */
    RIGHT_SIBLING;

    /**
     * Whether the insert is expressed relative to the parent itself rather than to one of its children.
     *
     * @return {@code true} for the first-child and last-child sides
     */
    public boolean isChildSide() {
      return this == FIRST_CHILD || this == LAST_CHILD;
    }
  }

  private static final long NO_NODE = -1L;

  private final long incarnationId;

  private final int revision;

  private final TargetKind targetKind;

  private final long parentKey;

  private final long nodeKey;

  private final @Nullable InsertionSide side;

  private WritePrecondition(final long incarnationId, final int revision, final TargetKind targetKind,
      final long parentKey, final long nodeKey, final @Nullable InsertionSide side) {
    if (revision < 0) {
      throw new IllegalArgumentException("The token revision must not be negative: " + revision);
    }
    this.incarnationId = incarnationId;
    this.revision = revision;
    this.targetKind = targetKind;
    this.parentKey = parentKey;
    this.nodeKey = nodeKey;
    this.side = side;
  }

  /**
   * The subtree of {@code nodeKey} is unchanged since {@code revision}: the node still exists and no
   * record in its subtree was modified afterwards. A change outside the subtree, including to an
   * ancestor or a sibling, is not a conflict. The document root as the node asks for the whole
   * resource, as {@link #resourceUnchanged(long, int)} does.
   *
   * @param incarnationId the unsigned 64-bit incarnation id the token names; every value is valid
   * @param revision the revision the token names
   * @param nodeKey the key of the subtree root
   * @return the precondition
   * @throws IllegalArgumentException if {@code revision} or {@code nodeKey} is negative
   */
  public static WritePrecondition subtreeUnchanged(final long incarnationId, final int revision, final long nodeKey) {
    requireNodeKey(nodeKey, "node");
    return new WritePrecondition(incarnationId, revision, TargetKind.SUBTREE, NO_NODE, nodeKey, null);
  }

  /**
   * The insertion point ({@code parentKey}, {@code anchorKey}, {@code side}) is unchanged since
   * {@code revision}. For a first-child or last-child insert the anchor is the parent; for a sibling
   * insert it is the child the new node is placed next to. An insert, delete or update elsewhere
   * under the parent is not a conflict, as long as it leaves the anchor and the neighbour on the
   * insertion side alone.
   *
   * @param incarnationId the unsigned 64-bit incarnation id the token names; every value is valid
   * @param revision the revision the token names
   * @param parentKey the key of the node the new node becomes a child of
   * @param anchorKey the key of the node the insert is expressed relative to
   * @param side the side of the anchor the new node is inserted on
   * @return the precondition
   * @throws IllegalArgumentException if {@code revision} or a key is negative, if a child side names
   *         an anchor other than the parent, or if a sibling side names the parent as the anchor
   */
  public static WritePrecondition insertionPointUnchanged(final long incarnationId, final int revision,
      final long parentKey, final long anchorKey, final InsertionSide side) {
    requireNonNull(side, "side");
    requireNodeKey(parentKey, "parent");
    requireNodeKey(anchorKey, "anchor");
    if (side.isChildSide() != (anchorKey == parentKey)) {
      throw new IllegalArgumentException(side.isChildSide()
          ? "A " + side + " insertion point is anchored at its parent " + parentKey + ", not at " + anchorKey
          : "A " + side + " insertion point is anchored at a child of its parent, not at the parent " + parentKey);
    }
    return new WritePrecondition(incarnationId, revision, TargetKind.INSERTION_POINT, parentKey, anchorKey, side);
  }

  /**
   * No revision was committed to the resource after {@code revision}. This is the deliberately coarse
   * form for a write to the whole document root or with no single node target.
   *
   * @param incarnationId the unsigned 64-bit incarnation id the token names; every value is valid
   * @param revision the revision the token names
   * @return the precondition
   * @throws IllegalArgumentException if {@code revision} is negative
   */
  public static WritePrecondition resourceUnchanged(final long incarnationId, final int revision) {
    return new WritePrecondition(incarnationId, revision, TargetKind.RESOURCE, NO_NODE, NO_NODE, null);
  }

  private static void requireNodeKey(final long nodeKey, final String role) {
    if (nodeKey < 0) {
      throw new IllegalArgumentException("The " + role + " key must not be negative: " + nodeKey);
    }
  }

  /**
   * The incarnation id the token names.
   *
   * @return the unsigned 64-bit id, carried in a {@code long}
   */
  public long incarnationId() {
    return incarnationId;
  }

  /**
   * The revision the token names.
   *
   * @return the revision, never negative
   */
  public int revision() {
    return revision;
  }

  /**
   * What must be unchanged.
   *
   * @return the target kind
   */
  public TargetKind targetKind() {
    return targetKind;
  }

  /**
   * The subtree root of a {@link TargetKind#SUBTREE} target, or the anchor of an
   * {@link TargetKind#INSERTION_POINT} target.
   *
   * @return the node key, or {@code -1} for a {@link TargetKind#RESOURCE} target
   */
  public long nodeKey() {
    return nodeKey;
  }

  /**
   * The parent of an {@link TargetKind#INSERTION_POINT} target.
   *
   * @return the node key, or {@code -1} for the other target kinds
   */
  public long parentKey() {
    return parentKey;
  }

  /**
   * The side of an {@link TargetKind#INSERTION_POINT} target.
   *
   * @return the side, or {@code null} for the other target kinds
   */
  public @Nullable InsertionSide side() {
    return side;
  }

  @Override
  public String toString() {
    final StringBuilder text = new StringBuilder(96).append(switch (targetKind) {
      case SUBTREE -> "subtree of node " + nodeKey;
      case INSERTION_POINT -> side + " insertion point at node " + nodeKey + " under parent " + parentKey;
      case RESOURCE -> "resource";
    });
    return text.append(" unchanged since revision ")
               .append(revision)
               .append(" of incarnation ")
               .append(ResourceConfiguration.formatIncarnationId(incarnationId))
               .toString();
  }
}
