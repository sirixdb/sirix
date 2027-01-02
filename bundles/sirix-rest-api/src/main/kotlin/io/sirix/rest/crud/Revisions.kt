package io.sirix.rest.crud

import io.sirix.api.NodeCursor
import io.sirix.api.NodeReadOnlyTrx
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.vertx.ext.web.RoutingContext
import java.time.Instant
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException

class Revisions {
    companion object {
        /** The ways to select revisions (REST-203); the members of one belong together. */
        private val SELECTIONS = listOf(
            listOf("revision"), listOf("revision-timestamp"), listOf("start-revision", "end-revision"),
            listOf("start-revision-timestamp", "end-revision-timestamp")
        )

        /**
         * REST-203: the revisions a read of the resource serializes, ascending and never empty. The
         * one reader of the revision selectors of GET and HEAD, so that both methods answer for the
         * same revisions and refuse the same selections; a selector is added here or nowhere.
         *
         * @throws IllegalArgumentException (400) if the selection is malformed or names a revision
         *   the resource does not have
         */
        fun <R, W> toSerialize(ctx: RoutingContext, manager: ResourceSession<R, W>): IntArray
                where R : NodeReadOnlyTrx,
                      R : NodeCursor,
                      W : NodeTrx,
                      W : NodeCursor {
            requireOneSelection(ctx)
            val startRevision = ctx.queryParam("start-revision").getOrNull(0)
            val endRevision = ctx.queryParam("end-revision").getOrNull(0)
            val startRevisionTimestamp = ctx.queryParam("start-revision-timestamp").getOrNull(0)
            val endRevisionTimestamp = ctx.queryParam("end-revision-timestamp").getOrNull(0)
            return when {
                startRevision != null && endRevision != null ->
                    parseIntRevisions(startRevision, endRevision, manager.mostRecentRevisionNumber)
                startRevisionTimestamp != null && endRevisionTimestamp != null -> {
                    val tspRevisions = parseTimestampRevisions(startRevisionTimestamp, endRevisionTimestamp)
                    getRevisionNumbers(manager, tspRevisions)
                }
                else -> single(ctx, manager)
            }
        }

        /**
         * The single revision a query on the resource reads as its context: selected by `revision` or
         * `revision-timestamp`, otherwise the most recent one.
         */
        fun <R, W> ofQueryContext(ctx: RoutingContext, manager: ResourceSession<R, W>): IntArray
                where R : NodeReadOnlyTrx,
                      R : NodeCursor,
                      W : NodeTrx,
                      W : NodeCursor {
            require(ctx.queryParam("start-revision").isEmpty() && ctx.queryParam("end-revision").isEmpty() &&
                    ctx.queryParam("start-revision-timestamp").isEmpty() && ctx.queryParam("end-revision-timestamp").isEmpty()) {
                "start-revision, end-revision, start-revision-timestamp and end-revision-timestamp are not supported on queries"
            }
            requireOneSelection(ctx)
            return single(ctx, manager)
        }

        private fun <R, W> single(ctx: RoutingContext, manager: ResourceSession<R, W>): IntArray
                where R : NodeReadOnlyTrx,
                      R : NodeCursor,
                      W : NodeTrx,
                      W : NodeCursor = getRevisionNumber(
            ctx.queryParam("revision").getOrNull(0), ctx.queryParam("revision-timestamp").getOrNull(0), manager
        )

        /**
         * REST-203: a request selects its revisions in one way or not at all. A second way, or one end of a
         * range without the other, would leave open which revisions the answer is about.
         *
         * @throws IllegalArgumentException (400) naming the selectors
         */
        private fun requireOneSelection(ctx: RoutingContext) {
            val given = SELECTIONS.filter { selection -> selection.any { ctx.queryParam(it).isNotEmpty() } }
            require(given.size <= 1) {
                "${given.joinToString { it.joinToString("/") }} select revisions in different ways: give one of them"
            }
            given.forEach { selection ->
                require(selection.all { ctx.queryParam(it).isNotEmpty() }) {
                    "${selection.joinToString(" and ")} must be given together"
                }
            }
        }

        fun <R, W> getRevisionNumber(rev: String?, revTimestamp: String?, manager: ResourceSession<R, W>): IntArray
                where R : NodeReadOnlyTrx,
                      R : NodeCursor,
                      W : NodeTrx,
                      W : NodeCursor {
            return if (rev != null) {
                // Validate instead of bare toInt(): "?revision=abc" previously threw a
                // NumberFormatException mapped to a generic 500, and out-of-range numbers
                // surfaced as low-level transaction errors. Both are client errors (400).
                val revisionNumber = requireIntParam("revision", rev)
                if (revisionNumber < 1 || revisionNumber > manager.mostRecentRevisionNumber) {
                    throw IllegalArgumentException(
                        "revision $revisionNumber out of range [1, ${manager.mostRecentRevisionNumber}]"
                    )
                }
                intArrayOf(revisionNumber)
            } else if (revTimestamp != null) {
                intArrayOf(revisionAt(manager, parseRevisionTimestamp(revTimestamp).toInstant()))
            } else {
                intArrayOf(manager.mostRecentRevisionNumber)
            }
        }

        /**
         * The committed revision that was the most recent one at [instant]; the first one for an
         * earlier instant. A resource without a commit has none, which is refused here and not by
         * whoever opens the revision, because HEAD opens none.
         *
         * @throws IllegalArgumentException (400) if the resource has no committed revision
         */
        private fun revisionAt(manager: ResourceSession<*, *>, instant: Instant): Int {
            val revision = maxOf(manager.getRevisionNumber(instant), 1)
            require(revision <= manager.mostRecentRevisionNumber) { "the resource has no committed revision" }
            return revision
        }

        /**
         * @throws IllegalArgumentException (400) if [revision] has none of the supported forms
         */
        fun parseRevisionTimestamp(revision: String): ZonedDateTime {
            // Try parsing as ZonedDateTime first (handles timestamps with full timezone like 2024-01-09T15:30:00Z[UTC])
            try {
                return ZonedDateTime.parse(revision)
            } catch (_: DateTimeParseException) {
                // Continue to try other formats
            }
            
            // Try parsing as OffsetDateTime (handles timestamps with timezone offset like 2024-01-09T15:30:00+01:00)
            try {
                return OffsetDateTime.parse(revision).toZonedDateTime()
            } catch (_: DateTimeParseException) {
                // Continue to try other formats
            }
            
            // Try parsing as LocalDateTime (ISO 8601 without timezone: 2024-01-09T15:30:00 or 2024-01-09T15:30)
            val revisionDateTime = try {
                LocalDateTime.parse(revision)
            } catch (_: DateTimeParseException) {
                // Try with space separator instead of T: 2024-01-09 15:30:00.SSS
                try {
                    LocalDateTime.parse(revision, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"))
                } catch (_: DateTimeParseException) {
                    // Try without milliseconds: 2024-01-09 15:30:00
                    try {
                        LocalDateTime.parse(revision, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
                    } catch (_: DateTimeParseException) {
                        // Try without seconds: 2024-01-09 15:30
                        try {
                            LocalDateTime.parse(revision, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"))
                        } catch (_: DateTimeParseException) {
                            throw IllegalArgumentException("not a timestamp: '$revision'")
                        }
                    }
                }
            }
            return revisionDateTime.atZone(ZoneOffset.UTC)
        }

        private fun <R, W> getRevisionNumbers(
            manager: ResourceSession<R, W>,
            revisions: Pair<ZonedDateTime, ZonedDateTime>
        ): IntArray
                where R : NodeReadOnlyTrx,
                      R : NodeCursor,
                      W : NodeTrx,
                      W : NodeCursor {
            val zdtFirstRevision = revisions.first
            val zdtLastRevision = revisions.second
            val firstRevisionNumber = revisionAt(manager, zdtFirstRevision.toInstant())
            val lastRevisionNumber = revisionAt(manager, zdtLastRevision.toInstant())

            // Validate ordering like parseIntRevisions: an inverted timestamp range produced an
            // EMPTY array, and downstream revisions[0] turned that into a 500.
            if (lastRevisionNumber < firstRevisionNumber) {
                throw IllegalArgumentException(
                    "invalid revision range [$firstRevisionNumber, $lastRevisionNumber]: " +
                            "end-revision-timestamp resolves to a revision before start-revision-timestamp"
                )
            }

            return ascendingRevisionArray(firstRevisionNumber, lastRevisionNumber)
        }

        /** An ascending int range is already distinct and ordered — no boxing/Set detour needed. */
        private fun ascendingRevisionArray(start: Int, end: Int): IntArray =
            if (end < start) IntArray(0) else IntArray(end - start + 1) { start + it }

        private fun parseIntRevisions(startRevision: String, endRevision: String, mostRecent: Int): IntArray {
            // Validate: non-numeric input 500'd, an inverted range silently produced an empty set,
            // and a huge end allocated an enormous IntArray. An end beyond the history is refused here
            // and not by whoever opens the revision, because HEAD opens none.
            val start = requireIntParam("start-revision", startRevision)
            val end = requireIntParam("end-revision", endRevision)
            require(start in 1..end && end <= mostRecent) {
                "invalid revision range [$start, $end]: must ascend within [1, $mostRecent]"
            }
            if (end - start > 1_000_000) {
                throw IllegalArgumentException("revision range too large: ${end - start + 1} revisions")
            }
            return ascendingRevisionArray(start, end)
        }

        private fun parseTimestampRevisions(
                startRevision: String,
                endRevision: String
        ): Pair<ZonedDateTime, ZonedDateTime> {
            val firstRevisionDateTime = parseRevisionTimestamp(startRevision)
            val lastRevisionDateTime = parseRevisionTimestamp(endRevision)

            return Pair(firstRevisionDateTime, lastRevisionDateTime)
        }
    }
}