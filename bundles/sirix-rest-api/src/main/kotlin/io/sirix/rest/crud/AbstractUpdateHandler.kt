package io.sirix.rest.crud

import io.sirix.access.ResourceConfiguration
import io.sirix.utils.Utf8
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import java.nio.charset.CharacterCodingException
import java.nio.file.Path
import java.time.Instant
import io.sirix.api.NodeCursor
import io.sirix.exception.SirixUsageException
import io.sirix.api.WritePrecondition.InsertionSide
import io.vertx.core.http.HttpHeaders

/**
 * REST-229: stages a change at the cursor. Whether the position exists at a node of this kind, and takes what
 * the body holds, is decided by the engine; its refusal is a fault of the request.
 *
 * @param insert the insertion mode as the request writes it
 * @throws IllegalArgumentException (400) naming the mode, the node and the reason, if the engine refuses the place
 */
internal inline fun stageAt(wtx: NodeCursor, insert: String, change: () -> Unit) {
    // The cursor moves with the change.
    val key = wtx.nodeKey
    val kind = wtx.kind
    try {
        change()
    } catch (refused: SirixUsageException) {
        // A more special refusal, such as that of a value that cannot be stored, has an answer of its own.
        if (refused.javaClass != SirixUsageException::class.java) {
            throw refused
        }
        throw IllegalArgumentException(
            "insert=$insert is not possible at node $key ($kind): ${refused.message?.trim()}", refused
        )
    }
}

abstract class AbstractUpdateHandler(protected val location: Path) {
    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")!!
        val resource = ctx.pathParam("resource")!!
        val nodeId: String? = ctx.queryParam("nodeId").getOrNull(0)
        val insertionMode: String? = ctx.queryParam("insert").getOrNull(0)

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resource, "resource")

        val document = ctx.body().buffer() ?: throw IllegalArgumentException("The request has no body")

        // A non-numeric nodeId must be a client error — toLongOrNull silently degraded
        // "?nodeId=abc" to "no nodeId", redirecting the update to the document root.
        val nodeIdAsLong = nodeId?.let { requireLongParam("nodeId", it) }

        update(databaseName, resource, nodeIdAsLong, insertionMode, document, ctx)

        return ctx.currentRoute()!!
    }

    /** TXN-921: `asString` would store U+FFFD in the place of bytes that are not UTF-8. */
    protected fun textOf(body: Buffer): String =
        try {
            Utf8.decode(body.bytes)
        } catch (e: CharacterCodingException) {
            throw IllegalArgumentException("The request body is not UTF-8", e)
        }

    protected abstract suspend fun update(
        databaseName: String,
        resPathName: String,
        nodeId: Long?,
        insertionMode: String?,
        document: Buffer,
        ctx: RoutingContext
    )

    /**
     * REST-223: the instant the request's `commitTimestamp` asks this update to record, or null
     * without one. Read before the writer is admitted, so an instant the resource cannot record is
     * refused before anything is staged.
     *
     * @throws IllegalArgumentException (400) naming `commitTimestamp` if the value is malformed, in the
     *   future or not representable, or if the resource takes no custom commit timestamps
     */
    protected fun getCommitTimestamp(ctx: RoutingContext, resourceConfig: ResourceConfiguration): Instant? {
        val instant = requestedCommitTimestamp(ctx) ?: return null
        require(resourceConfig.customCommitTimestamps()) {
            "commitTimestamp: the resource is not configured for custom commit timestamps."
        }
        return instant
    }

    /**
     * The target of an update in the terms of TXN-311 (REST-204): an insertion mode addresses the
     * insertion point beside or below the node, a replacement the node's subtree, and a request
     * that names the document root or no node at all the whole resource (REST-212).
     *
     * @param mode the insertion mode in upper case
     * @throws IllegalArgumentException (400) if [mode] is not an insertion mode of this route
     */
    internal fun writeTarget(cursor: NodeCursor, nodeId: Long?, mode: String): WriteTarget {
        if (nodeId == null) {
            return WriteTarget.RESOURCE
        }
        return when (mode) {
            "REPLACE" -> WriteTarget.subtree(nodeId)
            "ASFIRSTCHILD" -> WriteTarget.firstChildOf(nodeId)
            "ASLEFTSIBLING" -> WriteTarget.siblingOf(cursor, nodeId, InsertionSide.LEFT_SIBLING)
            "ASRIGHTSIBLING" -> WriteTarget.siblingOf(cursor, nodeId, InsertionSide.RIGHT_SIBLING)
            else -> throw IllegalArgumentException("Unsupported insertion mode '$mode'")
        }
    }

    /**
     * A successful update published exactly one surviving resource head, so the response carries
     * that head's token (REST-205) and a client can chain conditional writes without another read.
     *
     * @param publishedRevision the revision the update committed
     */
    protected fun putPublishedToken(ctx: RoutingContext, resourceConfig: ResourceConfiguration, publishedRevision: Int) {
        ctx.response().putHeader(HttpHeaders.ETAG, ConditionalToken.entityTag(resourceConfig, publishedRevision))
    }

    protected companion object {
        /** An update whose resource grew beyond this node key is answered without echoing the resource. */
        const val MAX_ECHOED_NODE_KEY = 5000L
    }
}
