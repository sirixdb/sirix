package io.sirix.rest.crud

import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import java.time.Instant

/*
 * What a query request says besides the query itself, read in one place. GET and POST evaluate the
 * query with these values; HEAD reads them only to refuse what GET refuses (REST-203).
 */

/**
 * The one reader of a result-window bound: the query string first, then the JSON body, as
 * `query` and `commitMessage` are read. A value that is not a decimal 64-bit integer answers
 * 400 naming the parameter (REST-203), before the query is evaluated.
 */
internal fun resultWindowBound(name: String, ctx: RoutingContext, jsonBody: JsonObject?): Long? {
    ctx.queryParam(name).getOrNull(0)?.let { return requireLongParam(name, it) }
    return jsonBody?.getValue(name)?.let { requireLongField(name, it) }
}

/**
 * The snapshot a query reads at, or null without one. Refuses a window that names only its end,
 * starts below 0 or ends before it starts, and a token without the window it continues.
 */
internal fun snapshotOf(ctx: RoutingContext, jsonBody: JsonObject?): QuerySnapshot? {
    val startResultSeqIndex = resultWindowBound("startResultSeqIndex", ctx, jsonBody)
    requireResultWindowPair(startResultSeqIndex, resultWindowBound("endResultSeqIndex", ctx, jsonBody))
    val token = QuerySnapshot.tokenOf(ctx, jsonBody)
    requireSnapshotResultWindow(startResultSeqIndex, token)
    return QuerySnapshot.fromRequest(token, startResultSeqIndex != null)
}

/** The instant an updating query asks its commits to record, or null without one. */
internal fun queryCommitTimestamp(ctx: RoutingContext, jsonBody: JsonObject?): Instant? {
    val value = ctx.queryParam("commitTimestamp").getOrElse(0) { jsonBody?.getString("commitTimestamp") } ?: return null
    return Revisions.parseRevisionTimestamp(value).toInstant()
}

/** Whether neither selector of the query's context revision is given, so that it is the implicit one. */
internal fun isContextRevisionImplicit(ctx: RoutingContext): Boolean =
    ctx.queryParam("revision").isEmpty() && ctx.queryParam("revision-timestamp").isEmpty()
