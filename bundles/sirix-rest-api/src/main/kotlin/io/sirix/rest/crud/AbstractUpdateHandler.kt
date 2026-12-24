package io.sirix.rest.crud

import io.sirix.access.ResourceConfiguration
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import java.nio.file.Path
import java.time.Instant
import io.sirix.api.NodeCursor
import io.sirix.api.WritePrecondition.InsertionSide
import io.sirix.utils.CommitTimestamps
import io.vertx.core.http.HttpHeaders


abstract class AbstractUpdateHandler(protected val location: Path) {
    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")!!
        val resource = ctx.pathParam("resource")!!
        val nodeId: String? = ctx.queryParam("nodeId").getOrNull(0)
        val insertionMode: String? = ctx.queryParam("insert").getOrNull(0)

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resource, "resource")

        val body = ctx.body().asString()!!

        // A non-numeric nodeId must be a client error — toLongOrNull silently degraded
        // "?nodeId=abc" to "no nodeId", redirecting the update to the document root.
        val nodeIdAsLong = nodeId?.let { requireLongParam("nodeId", it) }

        update(databaseName, resource, nodeIdAsLong, insertionMode, body, ctx)

        return ctx.currentRoute()!!
    }
    protected abstract suspend fun update(
        databaseName: String,
        resPathName: String,
        nodeId: Long?,
        insertionMode: String?,
        resFileToStore: String,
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
        val value = ctx.queryParam("commitTimestamp").getOrNull(0) ?: return null
        require(resourceConfig.customCommitTimestamps()) {
            "commitTimestamp: the resource is not configured for custom commit timestamps."
        }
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
