package io.sirix.index.path.summary;

/** What the caller of an insert knows about the name of the new member (TXN-914). */
public enum MemberLookup {
  /** Nothing. */
  NONE,

  /** The object had no member of this name in the revision that the transaction continues. */
  ABSENT_BEFORE,

  /** The object has no member of this name now, with everything the transaction changed. */
  ABSENT_NOW
}
