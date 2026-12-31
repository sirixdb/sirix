package io.sirix.rest.crud

import io.sirix.access.ResourceConfiguration
import io.sirix.api.NodeCursor
import io.sirix.api.ResourceSession
import io.sirix.utils.CommitTimestamps
import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import java.time.Instant

/**
 * Shared parse-and-precondition helpers for the REST handlers. Error status mapping belongs
 * to RequestFailureHandling; the conditional-write token and its check live in ConditionalWrite.
 */

/** Parse-or-400 for integer params. */
fun requireIntParam(name: String, value: String): Int =
    value.toIntOrNull() ?: throw IllegalArgumentException("$name must be an integer: '$value'")

/** Parse-or-400 for long params. */
fun requireLongParam(name: String, value: String): Long =
    value.toLongOrNull() ?: throw IllegalArgumentException("$name must be a long: '$value'")

/**
 * Parse-or-400 for a numeric field of a JSON request body, which the published schema declares an
 * integer (REST-203). The refusal names the offending JSON type rather than the value: the value
 * is as large as the request body, while its type is what the caller has to correct.
 */
fun requireLongField(name: String, value: Any): Long = when (value) {
    is Int -> value.toLong()
    is Long -> value
    else -> throw IllegalArgumentException("$name must be a JSON integer but was ${jsonTypeOf(value)}")
}

internal fun jsonTypeOf(value: Any): String = when (value) {
    is String -> "a string"
    is Boolean -> "a boolean"
    is JsonObject -> "an object"
    is JsonArray -> "an array"
    is Number -> "a number that is not a 64-bit integer"
    else -> "of another type"
}

/**
 * The result window's two bounds are one pair: `endResultSeqIndex` bounds the window
 * `startResultSeqIndex` opens, so on its own it describes no window at all and would leave the
 * response unbounded. The published schema requires them together, so a lone end bound is a 400
 * naming both parameters (REST-219). A negative start, or an end before the start, is refused as
 * well: it is a client error and not something to normalize silently.
 */
fun requireResultWindowPair(startResultSeqIndex: Long?, endResultSeqIndex: Long?) {
    if (startResultSeqIndex == null && endResultSeqIndex != null) {
        throw IllegalArgumentException(
            "endResultSeqIndex requires startResultSeqIndex: it bounds the window startResultSeqIndex " +
                "opens, and selects none on its own. Send both, or neither."
        )
    }
    if (startResultSeqIndex == null) return
    require(startResultSeqIndex >= 0) { "startResultSeqIndex must be >= 0 but is $startResultSeqIndex" }
    require(endResultSeqIndex == null || endResultSeqIndex >= startResultSeqIndex) {
        "endResultSeqIndex ($endResultSeqIndex) must be >= startResultSeqIndex ($startResultSeqIndex)"
    }
}

/**
 * A `snapshot` token pins the revisions one paged query reads across its windows (REST-403), so it
 * is meaningful only with the window it continues: on its own it would be read and then silently
 * ignored. A token without `startResultSeqIndex` is therefore a 400 naming both parameters.
 */
fun requireSnapshotResultWindow(startResultSeqIndex: Long?, snapshotToken: String?) {
    if (snapshotToken != null && startResultSeqIndex == null) {
        throw IllegalArgumentException(
            "snapshot requires startResultSeqIndex: it pins the revisions the window it continues " +
                "reads, and pins nothing on its own. Send both, or neither."
        )
    }
}

/**
 * Parses the `nodeId` of a DELETE strictly. It addresses one subtree, so it is only meaningful
 * with a resource in the path: given on a database or server-wide delete it would otherwise be
 * ignored and the delete widened to whole databases. Returns `null` when absent.
 *
 * @throws IllegalArgumentException (400) if `nodeId` is not a long, or is given without a resource
 */
fun requireSubtreeNodeId(ctx: RoutingContext): Long? {
    val raw = ctx.queryParam("nodeId").getOrNull(0) ?: return null
    val nodeId = requireLongParam("nodeId", raw)
    requireNotNull(ctx.pathParam("resource")) {
        "nodeId addresses a node of a resource and requires a resource in the path."
    }
    return nodeId
}

/**
 * REST-223: the instant the `commitTimestamp` of an update or a `PUT` asks the commit to record, or
 * null without one. It reads the request alone, so a value no commit can record is refused before
 * anything is opened, created or staged.
 *
 * @throws IllegalArgumentException (400) naming `commitTimestamp` if the value is malformed, in the
 *   future or not representable
 */
internal fun requestedCommitTimestamp(ctx: RoutingContext): Instant? {
    return requestedCommitTimestamp(ctx.queryParam("commitTimestamp").getOrNull(0))
}

internal fun requestedCommitTimestamp(value: String?): Instant? {
    if (value == null) return null
    val instant = try {
        val parsed = Revisions.parseRevisionTimestamp(value).toInstant()
        CommitTimestamps.toEpochMicros(parsed)
        parsed
    } catch (e: IllegalArgumentException) {
        throw IllegalArgumentException("commitTimestamp: ${e.message}", e)
    }
    require(!instant.isAfter(Instant.now())) { "commitTimestamp must not be in the future: '$value'" }
    return instant
}

/**
 * REST-223: the instant the request's `commitTimestamp` asks this write to record, or null
 * without one. Read before the writer is admitted, so an instant the resource cannot record is
 * refused before anything is staged.
 *
 * @throws IllegalArgumentException (400) naming `commitTimestamp` if the value is malformed, in the
 *   future or not representable, or if the resource takes no custom commit timestamps
 */
internal fun getCommitTimestamp(ctx: RoutingContext, resourceConfig: ResourceConfiguration): Instant? {
    val instant = requestedCommitTimestamp(ctx) ?: return null
    require(resourceConfig.customCommitTimestamps()) {
        "commitTimestamp: the resource is not configured for custom commit timestamps."
    }
    return instant
}

/**
 * Reject failed movement before a handler can serialize or mutate the previous cursor position.
 * Throws an [HttpException] carrying 404: the node key came from the request, so an unknown key
 * is a client-visible "not found", not an internal failure (an IllegalStateException surfaced
 * as 500).
 */
fun NodeCursor.moveToOrNotFound(nodeId: Long) {
    if (!moveTo(nodeId)) {
        throw HttpException(HttpResponseStatus.NOT_FOUND.code(), "Node with ID $nodeId not found.")
    }
}

/**
 * REST-203: the serializers fall back to the document root for a start key they cannot move to, so
 * a missing node must be rejected up front, in every selected revision, before a single byte or
 * ETag is produced.
 */
fun requireNodeInEveryRevision(manager: ResourceSession<*, *>, revisions: IntArray, nodeId: Long) {
    for (revision in revisions) {
        manager.beginNodeReadOnlyTrx(revision).use { rtx -> (rtx as NodeCursor).moveToOrNotFound(nodeId) }
    }
}
