/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.Arrays;

import static io.sirix.page.row.RowPageLayout.LANES;
import static io.sirix.page.row.RowPageLayout.LINK_LANES;
import static io.sirix.page.row.RowPageLayout.MAX_ROWS;
import static io.sirix.page.row.RowPageLayout.bits;
import static io.sirix.page.row.RowPageLayout.laneBytes;
import static io.sirix.page.row.RowPageLayout.sizeCode;

/** Chooses the form of the five lanes of a row and writes their descriptors (FMT-262). */
final class RowLaneEncoder {

  /** The codes of each lane, row by row. */
  final long[][] codes = new long[LANES][MAX_ROWS];
  final int[] widths = new int[LANES];

  /** The targets of a lane, relative to their roots, or absolute; sorted. */
  private final long[] sorted = new long[MAX_ROWS];
  private final long[] outliers = new long[MAX_ROWS];
  private final int[] outlierRows = new int[MAX_ROWS];

  // The best form of a link lane so far.
  private long bestBytes;
  private int bestWidth;
  private long bestBase;
  private boolean bestRelative;
  private boolean bestOutliers;

  private final long[] revisions = new long[RowPageLayout.MAX_REVISIONS_IN_DICTIONARY];

  /** Encode one link of the root of every row. */
  void encodeLink(final int lane, final RowRecords records, final RowSplitter rows, final RowBytes out) {
    final long[] links = records.link[lane];
    final int targets = collect(links, records, rows, true);
    if (targets == 0) {
      widths[lane] = 0;
      Arrays.fill(codes[lane], 0, rows.rows, 0);
      out.append(RowPageLayout.LINK_NULL, 2);
      return;
    }
    final boolean withNull = targets < rows.rows;
    final int outlierSize = Math.max(sizeCode(sorted[0]), sizeCode(sorted[targets - 1]));
    bestBytes = Long.MAX_VALUE;
    choose(rows.rows, targets, withNull, outlierSize, true);
    collect(links, records, rows, false);
    choose(rows.rows, targets, withNull, outlierSize, false);
    write(lane, links, records, rows, withNull, out);
  }

  private int collect(final long[] links, final RowRecords records, final RowSplitter rows, final boolean relative) {
    int targets = 0;
    for (int row = 0; row < rows.rows; row++) {
      final int root = rows.firstRecord[row];
      final long target = links[root];
      if (target != RowRecords.NO_LINK) {
        sorted[targets++] = relative
            ? target - records.key(root)
            : target;
      }
    }
    Arrays.sort(sorted, 0, targets);
    return targets;
  }

  /** Compare every width with the best form so far; the first of equal forms stays. */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void choose(final int rows, final int targets, final boolean withNull, final int outlierSize,
      final boolean relative) {
    final int marks = withNull
        ? 1
        : 0;
    final long largest = sorted[targets - 1] - sorted[0] + marks;
    final int fullWidth = bits(largest);
    for (int width = 0; width <= RowPageLayout.MAX_SHARED_BITS && laneBytes(rows, width) < bestBytes; width++) {
      RowFormDiagnostics.laneWidth();
      final boolean withOutliers = width < fullWidth;
      // The largest distance from the base that a code is left for.
      final long span = (1L << width) - 1 - marks - (withOutliers
          ? 1
          : 0);
      if (span < 0) {
        continue;
      }
      if (!withOutliers) {
        offer(laneBytes(rows, width) + (1L << sizeCode(sorted[0])), width, sorted[0], relative, false);
        return;
      }
      // Each target can be the base. The best one saves the most outliers for the size of the base.
      final long perOutlier = 2 + (1L << outlierSize);
      int high = 0;
      long base = 0;
      long fewest = Long.MAX_VALUE;
      for (int low = 0; low < targets; low++) {
        // Unsigned: two targets can be more than 2^63 apart.
        while (high < targets && Long.compareUnsigned(sorted[high] - sorted[low], span) <= 0) {
          high++;
        }
        final long bytes = (1L << sizeCode(sorted[low])) + (targets - (high - low)) * perOutlier;
        if (bytes < fewest) {
          fewest = bytes;
          base = sorted[low];
        }
      }
      offer(laneBytes(rows, width) + 2 + fewest, width, base, relative, true);
    }
  }

  private void offer(final long bytes, final int width, final long base, final boolean relative,
      final boolean withOutliers) {
    if (bytes < bestBytes) {
      bestBytes = bytes;
      bestWidth = width;
      bestBase = base;
      bestRelative = relative;
      bestOutliers = withOutliers;
    }
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void write(final int lane, final long[] links, final RowRecords records, final RowSplitter rows,
      final boolean withNull, final RowBytes out) {
    final int outlierCode = withNull
        ? 1
        : 0;
    final int marks = outlierCode + (bestOutliers
        ? 1
        : 0);
    final long span = (1L << bestWidth) - 1 - marks;
    final long[] code = codes[lane];
    int outside = 0;
    int size = 0;
    for (int row = 0; row < rows.rows; row++) {
      final int root = rows.firstRecord[row];
      final long target = links[root];
      if (target == RowRecords.NO_LINK) {
        code[row] = 0;
        continue;
      }
      final long relative = target - records.key(root);
      final long distance = (bestRelative
          ? relative
          : target) - bestBase;
      if (Long.compareUnsigned(distance, span) > 0) {
        code[row] = outlierCode;
        outlierRows[outside] = row;
        outliers[outside++] = relative;
        size = Math.max(size, sizeCode(relative));
      } else {
        code[row] = distance + marks;
      }
    }
    widths[lane] = bestWidth;
    final int baseSize = sizeCode(bestBase);
    out.append(bestWidth | (withNull
        ? RowPageLayout.LINK_NULL
        : 0) | (bestOutliers
            ? RowPageLayout.LINK_OUTLIERS
            : 0)
        | (bestRelative
            ? RowPageLayout.LINK_RELATIVE
            : 0)
        | baseSize << RowPageLayout.LINK_BASE_SHIFT | size << RowPageLayout.LINK_OUTLIER_SHIFT, 2);
    out.append(bestBase, 1 << baseSize);
    if (bestOutliers) {
      out.append(outside, 2);
      for (int i = 0; i < outside; i++) {
        out.append(outlierRows[i], 2);
      }
      for (int i = 0; i < outside; i++) {
        out.append(outliers[i], 1 << size);
      }
    }
  }

  /** Encode one revision of every row; a row of removed markers has none. */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  void encodeRevision(final int lane, final RowRecords records, final RowSplitter rows, final RowBytes out) {
    final long[] values = lane == LINK_LANES
        ? records.previousRevision
        : records.lastRevision;
    final long[] code = codes[lane];
    long least = Long.MAX_VALUE;
    long most = Long.MIN_VALUE;
    int different = 0;
    for (int row = 0; row < rows.rows; row++) {
      final int root = rows.firstRecord[row];
      code[row] = 0;
      if (records.kind[root] == RowRecordKinds.REMOVED) {
        continue;
      }
      final long revision = values[root];
      least = Math.min(least, revision);
      most = Math.max(most, revision);
      if (different <= RowPageLayout.MAX_REVISIONS_IN_DICTIONARY) {
        int place = 0;
        while (place < different && revisions[place] != revision) {
          place++;
        }
        if (place == different) {
          if (different < RowPageLayout.MAX_REVISIONS_IN_DICTIONARY) {
            revisions[different] = revision;
          }
          different++;
        }
        code[row] = place;
      }
    }
    if (different == 0) {
      widths[lane] = 0;
      out.append(0, 3);
      return;
    }
    final int width = bits(most - least);
    final int size = Math.max(sizeCode(least), sizeCode(most));
    final int placeWidth = bits(different - 1L);
    if (different <= RowPageLayout.MAX_REVISIONS_IN_DICTIONARY
        && laneBytes(rows.rows, placeWidth) + 1 + ((long) different << size) < laneBytes(rows.rows, width)
            + (1L << sizeCode(least))) {
      widths[lane] = placeWidth;
      out.append(placeWidth | RowPageLayout.REVISION_DICTIONARY | size << RowPageLayout.REVISION_SIZE_SHIFT, 2);
      out.append(different, 1);
      for (int place = 0; place < different; place++) {
        out.append(revisions[place], 1 << size);
      }
      return;
    }
    for (int row = 0; row < rows.rows; row++) {
      final int root = rows.firstRecord[row];
      code[row] = records.kind[root] == RowRecordKinds.REMOVED
          ? 0
          : values[root] - least;
    }
    widths[lane] = width;
    out.append(width | sizeCode(least) << RowPageLayout.REVISION_SIZE_SHIFT, 2);
    out.append(least, 1 << sizeCode(least));
  }
}
