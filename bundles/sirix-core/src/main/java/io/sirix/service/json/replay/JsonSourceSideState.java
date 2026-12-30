package io.sirix.service.json.replay;

import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import it.unimi.dsi.fastutil.ints.Int2ObjectSortedMap;

import static java.util.Objects.requireNonNull;

/** The side state of a revision that is replayed from an open source resource. */
public record JsonSourceSideState(JsonNodeReadOnlyTrx source,
    JsonReplayManifest manifest) implements JsonReplaySideState {

  public JsonSourceSideState {
    requireNonNull(source);
    requireNonNull(manifest);
  }

  @Override
  public JsonReplayPaths.Changes importPaths(final StorageEngineWriter target) {
    return JsonReplayPaths.importChanges(source, target, manifest);
  }

  @Override
  public void importHistory(final StorageEngineWriter target) {
    JsonReplayHistory.importChanges(source, target, manifest);
  }

  @Override
  public Int2ObjectSortedMap<String> keptNames(final Int2ObjectSortedMap<String> before) {
    final var reader = source.getStorageEngineReader();
    return reader.getNamePage(reader.getActualRevisionRootPage()).keptJsonNames(reader);
  }

  @Override
  public boolean derivesStatistics() {
    return false;
  }
}
