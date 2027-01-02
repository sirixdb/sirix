package io.sirix.index.path;

import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import io.sirix.index.path.summary.PathSummaryReader;

import java.util.Set;

public abstract class AbstractPCRCollector implements PCRCollector {
  public PCRValue getPcrValue(Set<Path<QNm>> paths, PathSummaryReader reader) {
    var maxPCR = reader.getMaxNodeKey();
    var pathClassRecords = reader.getPCRsForPaths(paths);
    boolean nameRepeated = false;
    for (final var keys = pathClassRecords.iterator(); keys.hasNext() && !nameRepeated;) {
      nameRepeated = reader.isNameRepeatedAlong(keys.nextLong());
    }
    return PCRValue.getInstance(maxPCR, pathClassRecords, nameRepeated);
  }
}
