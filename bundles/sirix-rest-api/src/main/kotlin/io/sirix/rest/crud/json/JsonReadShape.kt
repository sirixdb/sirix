package io.sirix.rest.crud.json

import io.sirix.api.json.JsonResourceSession
import io.sirix.rest.crud.requireIntParam
import io.sirix.rest.crud.requireLongParam
import io.vertx.ext.web.RoutingContext

/**
 * The numeric parameters that shape the body of a JSON read, parsed by one reader for GET, which
 * serializes with them, and HEAD, which only refuses what GET refuses (REST-203).
 */
internal class JsonReadShape private constructor(
    /** Records of one page of the record pagination; null reads the subtree at once. */
    val nextTopLevelNodes: Int?,
    val startNodeKey: Long?,
    val numberOfNodes: Long?,
    val maxChildren: Long?,
    val maxLevel: Long?
) {
    /**
     * REST-203: a page of a subtree continues inside it, in every selected revision.
     *
     * @throws IllegalArgumentException (400) if the start key is not in the subtree of [nodeId]
     */
    fun requireCursorInSubtree(manager: JsonResourceSession, revisions: IntArray, nodeId: Long?) {
        if (nodeId == null || startNodeKey == null) {
            return
        }
        for (revision in revisions) {
            manager.beginNodeReadOnlyTrx(revision).use { rtx ->
                require(rtx.moveTo(startNodeKey)) { "startNodeKey must exist inside the nodeId subtree" }
                while (rtx.nodeKey != nodeId && rtx.moveToParent()) {
                    // Climbs to the subtree root or to the document root.
                }
                require(rtx.nodeKey == nodeId) { "startNodeKey must exist inside the nodeId subtree" }
            }
        }
    }

    companion object {
        /** @throws IllegalArgumentException (400) naming the parameter that is not a decimal integer */
        fun of(ctx: RoutingContext): JsonReadShape {
            rejectRetiredPaginationParameter(ctx)
            fun long(name: String): Long? = ctx.queryParam(name).getOrNull(0)?.let { requireLongParam(name, it) }
            return JsonReadShape(
                ctx.queryParam("nextTopLevelNodes").getOrNull(0)?.let { requireIntParam("nextTopLevelNodes", it) },
                long(START_NODE_KEY_PARAM), long("numberOfNodes"), long("maxChildren"), long("maxLevel")
            )
        }
    }
}
