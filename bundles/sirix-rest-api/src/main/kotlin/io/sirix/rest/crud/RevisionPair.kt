package io.sirix.rest.crud

import io.sirix.api.json.JsonResourceSession
import io.vertx.ext.web.RoutingContext
import java.nio.file.Path

/**
 * REST-312: the two revisions a diff compares, the older one first. Each is given by its number or by
 * a point in time, for the flat list and for the tree alike.
 */
internal class RevisionPair private constructor(private val first: Side, private val second: Side) {

    private class Side(val name: String, val number: Int?, val timestamp: String?) {
        fun resolve(session: JsonResourceSession): Int {
            val recent = session.mostRecentRevisionNumber
            require(number == null || number <= recent) { "$name ($number) must be at most $recent, the most recent revision." }
            return number ?: Revisions.getRevisionNumber(null, timestamp, session)[0]
        }
    }

    /**
     * The revision numbers in [session].
     *
     * @throws IllegalArgumentException (400) if the resource does not have them or they do not ascend
     */
    fun resolve(session: JsonResourceSession): Pair<Int, Int> {
        val old = first.resolve(session)
        val new = second.resolve(session)
        requireAscending(old, new)
        return old to new
    }

    companion object {
        /** @throws IllegalArgumentException (400) if a side is missing, given twice, malformed or out of order */
        fun of(ctx: RoutingContext): RevisionPair {
            val first = side(ctx, "first-revision")
            val second = side(ctx, "second-revision")
            require(first.number == null || first.number >= 1) { "first-revision (${first.number}) must be >= 1." }
            if (first.number != null && second.number != null) {
                requireAscending(first.number, second.number)
            }
            return RevisionPair(first, second)
        }

        private fun side(ctx: RoutingContext, name: String): Side {
            val number = ctx.queryParam(name).firstOrNull()
            val timestamp = ctx.queryParam("$name-timestamp").firstOrNull()
            require((number == null) != (timestamp == null)) {
                "$name must be specified, either as $name or as $name-timestamp."
            }
            timestamp?.let(Revisions::parseRevisionTimestamp)
            return Side(name, number?.let { requireIntParam(name, it) }, timestamp)
        }

        private fun requireAscending(first: Int, second: Int) {
            require(first < second) { "first-revision ($first) must be less than second-revision ($second)." }
        }
    }
}

/**
 * Runs [block] on the JSON resource a diff request addresses and on the pair of revisions it names. An
 * absent database or resource is refused first (404), then one in another format, then the pair (400).
 */
internal fun <T> withJsonSession(
    location: Path, ctx: RoutingContext, database: String, resource: String, block: (JsonResourceSession, RevisionPair) -> T
): T = openStoredDatabaseOrNotFound(location.resolve(database)).use { db ->
    db.beginSessionOrNotFound(resource).use { session ->
        require(session is JsonResourceSession) { "Diffing is only supported for JSON resources." }
        block(session, RevisionPair.of(ctx))
    }
}
