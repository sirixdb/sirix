package io.sirix.format.corpus;

/**
 * Why the page bytes of a corpus store may differ between two runs of the generator. The list is
 * closed: FMT-406 names every one of them, and a difference for any other reason is a fault.
 */
enum CorpusVariation {
  /** The resource salts its record pages from the operating system's random source (FMT-206). */
  SALT,
  /** The resource stamps its revisions with the wall clock because it takes no custom timestamps. */
  CLOCK,
  /** A graph of vectors draws the level of each vertex at random. */
  VECTOR_LEVEL,
  /** The change log draws an identity for each publication at random. */
  PUBLICATION_IDENTITY,
  /** Pages are encrypted under a key and nonces drawn at random. */
  ENCRYPTION,
  /** Pages are compressed by a library of the platform, whose output depends on its version. */
  PLATFORM_COMPRESSOR
}
