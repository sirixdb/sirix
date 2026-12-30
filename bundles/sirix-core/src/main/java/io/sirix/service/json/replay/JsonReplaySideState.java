package io.sirix.service.json.replay;

import io.sirix.api.StorageEngineWriter;
import it.unimi.dsi.fastutil.ints.Int2ObjectSortedMap;

/**
 * What a replayed revision changes beside its nodes: the path summary, the node history and the
 * names that no node carries.
 */
public interface JsonReplaySideState {

  /** Install the changed classes of the path summary. */
  JsonReplayPaths.Changes importPaths(StorageEngineWriter target);

  /** Install the changed node histories. */
  void importHistory(StorageEngineWriter target);

  /**
   * The kept entries of removed names (FMT-503) in the revision, read after everything else.
   *
   * @param before those of the revision before
   */
  Int2ObjectSortedMap<String> keptNames(Int2ObjectSortedMap<String> before);

  /**
   * Whether the importer has to derive the path statistics from the changed values, because the side
   * state does not hold them.
   */
  boolean derivesStatistics();
}
