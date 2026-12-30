package io.sirix.service.json.replay;

import io.sirix.api.StorageEngineWriter;

/** What a replayed revision changes beside its nodes: the path summary and the node history. */
public interface JsonReplaySideState {

  /** Install the changed classes of the path summary. */
  JsonReplayPaths.Changes importPaths(StorageEngineWriter target);

  /** Install the changed node histories. */
  void importHistory(StorageEngineWriter target);

  /**
   * Whether the importer has to derive the path statistics from the changed values, because the side
   * state does not hold them.
   */
  boolean derivesStatistics();
}
