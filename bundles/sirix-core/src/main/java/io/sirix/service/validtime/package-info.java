/**
 * Changing or deleting a record for a part of its valid time (spec/VTP-valid-time-split.md).
 *
 * <p>
 * Users name the part with {@link io.sirix.service.validtime.ValidTimeRange} and the change with
 * {@link io.sirix.service.validtime.ValidTimeSplitPatch}, and get refusals as
 * {@link io.sirix.service.validtime.ValidTimeSplitException}, whose
 * {@link io.sirix.service.validtime.ValidTimeSplitError} says why. Everything else is internal.
 */
@NullMarked
package io.sirix.service.validtime;

import org.jspecify.annotations.NullMarked;
