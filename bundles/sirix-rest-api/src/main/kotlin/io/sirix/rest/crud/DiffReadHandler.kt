package io.sirix.rest.crud

import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.access.trx.node.InternalResourceSession
import io.sirix.service.json.serialize.DiffReadCancelledException
import io.sirix.service.json.serialize.DiffReadSerializer
import io.sirix.service.json.serialize.DiffReadWork
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpMethod
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.OutputStream
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.concurrent.withLock

/**
 * The diff-annotated read on the resource GET route (REST-301) and its diff-tree form on the diff
 * route (REST-312). Both run the same computation; they differ in parameter names and envelope.
 */
internal class DiffReadHandler(private val location: Path, private val accumulationLimit: Long) {
    /** The validated question of either form. The new revision stays unresolved until a session is open. */
    private class Request(
        val database: String, val resource: String, val oldRevision: Int, val newRevision: String?,
        val newTimestamp: String? = null, val nodeId: Long = 0L, val oldSide: Boolean = false,
        val first: Long = -1L, val firstOld: Boolean = false, val last: Long = -1L, val lastOld: Boolean = false,
        val maxLevel: Long = Long.MAX_VALUE, val budget: Int = CHANGE_BUDGET, val runMin: Int = RUN_MIN,
        val pretty: Boolean = false, val tree: Boolean = false
    )

    suspend fun handle(ctx: RoutingContext, database: String, resource: String, observer: DiffReadWork.Observer?) {
        require(ctx.request().method() == HttpMethod.GET) { "diffAgainst is supported on GET only" }
        val oldRevision = requireIntParam("diffAgainst", ctx.queryParam("diffAgainst").first())
        require(oldRevision >= 1) { "diffAgainst must be at least 1" }
        val metadata = ctx.queryParam("withMetaData").firstOrNull()
        require(metadata != null && metadata != "nodeKey" && metadata != "nodeKeyAndChildCount") {
            "diffAgainst requires full withMetaData"
        }
        // A body `query` cannot arrive: only GET reaches this point, and its route has no body handler.
        for (parameter in REFUSED) {
            require(ctx.queryParam(parameter).isEmpty()) { "$parameter is not supported with diffAgainst" }
        }

        val nodeId = ctx.queryParam("nodeId").firstOrNull()?.let { requireLongParam("nodeId", it) } ?: 0L
        val rootSide = ctx.queryParam("rootSide").firstOrNull() ?: "new"
        require(rootSide == "old" || rootSide == "new") { "rootSide must be old or new" }
        val first = ctx.queryParam("startNodeKey").firstOrNull()?.let { requireLongParam("startNodeKey", it) }
        val last = ctx.queryParam("lastChildKey").firstOrNull()?.let { requireLongParam("lastChildKey", it) }
        val firstSide = ctx.queryParam("startNodeSide").firstOrNull()
        val lastSide = ctx.queryParam("lastChildSide").firstOrNull()
        val hasRange = first != null || last != null || firstSide != null || lastSide != null
        if (hasRange) {
            require(first != null && first >= 0 && last != null && last >= 0) {
                "startNodeKey and lastChildKey must specify a non-negative child range together"
            }
            require(firstSide == "old" || firstSide == "new") { "startNodeSide must be old or new" }
            require(lastSide == "old" || lastSide == "new") { "lastChildSide must be old or new" }
        }
        val maxLevel = ctx.queryParam("maxLevel").firstOrNull()?.let { requireLongParam("maxLevel", it) }
            ?: Long.MAX_VALUE
        require(maxLevel >= 1) { "maxLevel must be at least 1" }
        respond(ctx, observer, Request(
            database, resource, oldRevision, ctx.queryParam("revision").firstOrNull(),
            ctx.queryParam("revision-timestamp").firstOrNull(), nodeId, rootSide == "old",
            first ?: -1L, firstSide == "old", last ?: -1L, lastSide == "old", maxLevel, changeBudget(ctx), runMin(ctx),
            ctx.queryParam("prettyPrint").isNotEmpty()
        ))
    }

    /** REST-312 and REST-313: `GET /{database}/{resource}/diff?format=tree`. */
    suspend fun handleTree(ctx: RoutingContext, database: String, resource: String, observer: DiffReadWork.Observer?) {
        for (parameter in REFUSED_ON_TREE) {
            require(ctx.queryParam(parameter).isEmpty()) { "$parameter is not supported with format=tree" }
        }
        val pair = requireRevisionPair(ctx)
        val scope = nodeKey(ctx, "startNodeKey", 0)
        val scopeSide = side(ctx, "startSide")
        require(scope != null || scopeSide == null) { "startSide requires startNodeKey" }
        val hasRange = RANGE_ON_TREE.any { ctx.queryParam(it).isNotEmpty() }
        if (hasRange) {
            require(scope != null) { "a child range requires startNodeKey" }
            for (parameter in RANGE_ON_TREE) {
                require(ctx.queryParam(parameter).isNotEmpty()) { "a child range requires $parameter" }
            }
        }
        respond(ctx, observer, Request(
            database, resource, pair.first, pair.second.toString(), nodeId = scope ?: 0L, oldSide = scopeSide == "old",
            // The document node is never a child, so a bound of key 0 is malformed (REST-307).
            first = nodeKey(ctx, "firstChildKey", 1) ?: -1L, firstOld = side(ctx, "firstChildSide") == "old",
            last = nodeKey(ctx, "lastChildKey", 1) ?: -1L, lastOld = side(ctx, "lastChildSide") == "old",
            budget = changeBudget(ctx), runMin = runMin(ctx), tree = true
        ))
    }

    private fun changeBudget(ctx: RoutingContext): Int {
        val budget = ctx.queryParam("changeBudget").firstOrNull()?.let { requireIntParam("changeBudget", it) }
            ?: CHANGE_BUDGET
        require(budget >= 4) { "changeBudget must be at least 4" }
        return budget
    }

    private fun runMin(ctx: RoutingContext): Int {
        val runMin = ctx.queryParam("runMin").firstOrNull()?.let { requireIntParam("runMin", it) } ?: RUN_MIN
        require(runMin >= 0) { "runMin must be non-negative" }
        return runMin
    }

    private fun nodeKey(ctx: RoutingContext, name: String, minimum: Long): Long? {
        val key = ctx.queryParam(name).firstOrNull()?.let { requireLongParam(name, it) }
        require(key == null || key >= minimum) { "$name must be at least $minimum" }
        return key
    }

    private fun side(ctx: RoutingContext, name: String): String? {
        val side = ctx.queryParam(name).firstOrNull()
        require(side == null || side == "old" || side == "new") { "$name must be old or new" }
        return side
    }

    private suspend fun respond(ctx: RoutingContext, observer: DiffReadWork.Observer?, request: Request) {
        val cancelled = cancelledOnClose(ctx, observer)
        val work = DiffReadWork(cancelled::get, observer)

        try {
            val body = withContext(Dispatchers.IO) {
                observer?.workerStarted()
                try {
                    work.check()
                    read(request, work)
                } finally {
                    observer?.workerFinished()
                }
            }
            if (!cancelled.get()) {
                ctx.response().setStatusCode(200)
                    .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                    .putHeader("Sirix-Diff-Source", body.source)
                    .end(body.buffer)
            }
        } catch (_: DiffReadCancelledException) {
            // Connection already closed: only this request's work throws it, and only after its
            // close handler set the flag, which is never reset. Both read transactions were
            // released by their owning scopes; do not try to serialize an error.
        }
    }

    private data class Result(val buffer: Buffer, val source: String)

    /** Write the serializer's chunks into the actual HTTP response buffer, with no full-body copy. */
    private class ResponseOutput : OutputStream() {
        val buffer: Buffer = Buffer.buffer(8192)

        override fun write(value: Int) { buffer.appendByte(value.toByte()) }

        override fun write(bytes: ByteArray, offset: Int, length: Int) {
            buffer.appendBytes(bytes, offset, length)
        }
    }

    private fun read(request: Request, work: DiffReadWork): Result {
        val database = request.database
        val resource = request.resource
        val oldRevision = request.oldRevision
        val path = location.resolve(database)
        if (!Databases.existsDatabase(path)) throw HttpException(404, "Database not found")
        require(Databases.getDatabaseType(path) == DatabaseType.JSON) {
            "Diffs support JSON resources only"
        }
        return Databases.openJsonDatabase(path).use { db ->
            if (!db.existsResource(resource)) throw HttpException(404, "Resource not found")
            db.beginResourceSession(resource).use sessionScope@ { session ->
                val lock = (session as InternalResourceSession<*, *>).commitLock
                for (attempt in 0..1) {
                    val incarnation = lock.withLock { session.resourceConfig.incarnationId }
                    val revision = Revisions.getRevisionNumber(request.newRevision, request.newTimestamp, session)[0]
                    require(oldRevision < revision) { "diffAgainst must be less than the new revision" }
                    val old = session.beginNodeReadOnlyTrx(oldRevision)
                    work.readerOpened()
                    val result = try {
                        val new = session.beginNodeReadOnlyTrx(revision)
                        work.readerOpened()
                        try {
                            if (request.nodeId != 0L) {
                                val selected = if (request.oldSide) old else new
                                work.position(request.nodeId, selected)
                                selected.moveToOrNotFound(request.nodeId)
                            }
                            val source = DiffReadSource.select(session.resourceConfig, database, resource,
                                incarnation, oldRevision, revision, accumulationLimit, work)
                            val output = ResponseOutput()
                            val serializer = DiffReadSerializer(
                                old, new, database, resource, request.nodeId, request.oldSide,
                                request.first, request.firstOld, request.last, request.lastOld, request.maxLevel,
                                request.budget, request.runMin, request.pretty, output, work, source?.candidates
                            )
                            if (request.tree) serializer.serializeTree() else serializer.serialize()
                            Result(output.buffer, source?.name ?: "computed")
                        } finally {
                            new.close()
                            work.readerClosed()
                        }
                    } finally {
                        old.close()
                        work.readerClosed()
                    }
                    // Do not hold the commit lock during reader admission or comparison:
                    // history retirement fences readers before acquiring this lock.
                    if (lock.withLock { session.resourceConfig.incarnationId == incarnation }) {
                        return@sessionScope result
                    }
                }
                throw IllegalStateException("Resource history changed repeatedly while computing the diff")

            }
        }
    }

    companion object {
        private const val CHANGE_BUDGET = 5000
        private const val RUN_MIN = 8
        private val REFUSED = arrayOf(
            "query", "maxChildren", "numberOfNodes", "nextTopLevelNodes",
            "start-revision", "end-revision", "start-revision-timestamp", "end-revision-timestamp"
        )
        private val DIFF_ONLY = arrayOf("rootSide", "lastChildKey", "lastChildSide", "changeBudget", "runMin")

        /**
         * REST-312: parameters whose silent loss would change the question: those of the flat diff and
         * those of the resource read.
         */
        private val REFUSED_ON_TREE = arrayOf(
            "maxDepth", "include-data", "diffAgainst", "withMetaData", "revision", "revision-timestamp", "nodeId", "rootSide",
            "startNodeSide", "maxLevel"
        )

        /** REST-313: the four members of a child range; one never comes without the others. */
        private val RANGE_ON_TREE = arrayOf("firstChildKey", "firstChildSide", "lastChildKey", "lastChildSide")

        /**
         * REST-310: a flag that turns true once the client of [ctx] is gone. The notification runs on the
         * event loop, also while the request computes on another thread. Vert.x reports a close only to a
         * handler installed before it, so a client that left during authentication is asked for here.
         */
        fun cancelledOnClose(ctx: RoutingContext, observer: DiffReadWork.Observer?): AtomicBoolean {
            val cancelled = AtomicBoolean()
            val onClose = {
                if (cancelled.compareAndSet(false, true)) observer?.httpClosed()
            }
            ctx.response().closeHandler { onClose() }
            if (ctx.response().closed()) onClose()
            return cancelled
        }

        fun rejectWithoutDiff(ctx: RoutingContext) {
            for (parameter in DIFF_ONLY) {
                require(ctx.queryParam(parameter).isEmpty()) { "$parameter requires diffAgainst" }
            }
            ctx.queryParam("startNodeSide").firstOrNull()?.let {
                require(it == "new" && ctx.queryParam("startNodeKey").isNotEmpty()) {
                    "startNodeSide on a plain read must be new and accompany startNodeKey"
                }
            }
        }
    }
}
