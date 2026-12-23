package io.sirix.rest.crud

import io.sirix.api.NodeCursor
import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.http.HttpHeaders
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException

/**
 * Shared parse-and-precondition helpers for the REST handlers. Error status mapping belongs
 * to RequestFailureHandling; REST-218 owns the node-hash precondition error contract.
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

private fun jsonTypeOf(value: Any): String = when (value) {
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
 * naming both parameters (REST-219).
 */
fun requireResultWindowPair(startResultSeqIndex: Long?, endResultSeqIndex: Long?) {
    if (startResultSeqIndex == null && endResultSeqIndex != null) {
        throw IllegalArgumentException(
            "endResultSeqIndex requires startResultSeqIndex: it bounds the window startResultSeqIndex " +
                "opens, and selects none on its own. Send both, or neither."
        )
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
 * A request omitted the precondition header its target requires (REST-218). A dedicated type so
 * the failure mapping can answer 400 for exactly this client error and leave every other
 * IllegalStateException a 500.
 */
class MissingPreconditionException(message: String) : RuntimeException(message)

/**
 * Ends every refusal of [checkNodeHashPrecondition] (REST-218). A stale hash needs it too: a
 * `metadata.hash` whose hexadecimal digits hold no letter reads as another, valid decimal hash.
 */
private const val ACCEPTED_NODE_HASH_FORM =
    "If-Match takes the node hash as the ETag response header carries it: a signed decimal 64-bit " +
        "integer, bare or in double quotes. The hexadecimal metadata.hash is not accepted."

/**
 * Optimistic-concurrency precondition shared by the update and delete paths: the standard
 * "If-Match" header (preferred) or the legacy request-"ETag" header must carry the node hash
 * (RFC 7232 quotes are stripped). Callers gate on hashType/document-root themselves — see the
 * design-gap note on AbstractUpdateHandler.checkHashCode.
 */
fun checkNodeHashPrecondition(ctx: RoutingContext, actualHash: Long) {
    val rawHash = ctx.request().getHeader("If-Match")
        ?: ctx.request().getHeader(HttpHeaders.ETAG)
        ?: throw MissingPreconditionException(
            "Hash code is missing in If-Match (or legacy ETag) HTTP-Header. $ACCEPTED_NODE_HASH_FORM"
        )
    val hashCode = rawHash.trim().removeSurrounding("\"")

    if (actualHash != (hashCode.toLongOrNull()
            ?: throw IllegalArgumentException(
                "If-Match (or legacy ETag) is not a decimal node hash: '$rawHash'. $ACCEPTED_NODE_HASH_FORM"
            ))
    ) {
        throw HttpException(
            HttpResponseStatus.BAD_REQUEST.code(),
            "If-Match (or legacy ETag) does not match the current node hash. " +
                "Someone might have changed the resource in the meantime. $ACCEPTED_NODE_HASH_FORM"
        )
    }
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
