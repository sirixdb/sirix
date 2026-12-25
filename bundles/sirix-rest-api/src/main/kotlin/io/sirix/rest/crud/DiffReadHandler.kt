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

/** REST-301: the opt-in diff metadata mode on the existing resource GET route. */
internal class DiffReadHandler(private val location: Path, private val accumulationLimit: Long) {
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
        val budget = ctx.queryParam("changeBudget").firstOrNull()?.let { requireIntParam("changeBudget", it) } ?: 5000
        val runMin = ctx.queryParam("runMin").firstOrNull()?.let { requireIntParam("runMin", it) } ?: 8
        require(maxLevel >= 1) { "maxLevel must be at least 1" }
        require(budget >= 4) { "changeBudget must be at least 4" }
        require(runMin >= 0) { "runMin must be non-negative" }
        val newRevision = ctx.queryParam("revision").firstOrNull()
        val newTimestamp = ctx.queryParam("revision-timestamp").firstOrNull()
        val pretty = ctx.queryParam("prettyPrint").isNotEmpty()
        val cancelled = cancelledOnClose(ctx, observer)
        val work = DiffReadWork(cancelled::get, observer)

        try {
            val body = withContext(Dispatchers.IO) {
                observer?.workerStarted()
                try {
                    work.check()
                    read(database, resource, nodeId, rootSide, oldRevision, newRevision, newTimestamp,
                        first, firstSide == "old", last, lastSide == "old", maxLevel, budget, runMin, pretty, work)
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

    private fun read(
        database: String, resource: String, nodeId: Long, rootSide: String, oldRevision: Int,
        newRevision: String?, newTimestamp: String?, first: Long?, firstOld: Boolean, last: Long?, lastOld: Boolean, maxLevel: Long,
        budget: Int, runMin: Int, pretty: Boolean, work: DiffReadWork
    ): Result {
        val path = location.resolve(database)
        if (!Databases.existsDatabase(path)) throw HttpException(404, "Database not found")
        require(Databases.getDatabaseType(path) == DatabaseType.JSON) {
            "diffAgainst supports JSON resources only"
        }
        return Databases.openJsonDatabase(path).use { db ->
            if (!db.existsResource(resource)) throw HttpException(404, "Resource not found")
            db.beginResourceSession(resource).use sessionScope@ { session ->
                val lock = (session as InternalResourceSession<*, *>).commitLock
                for (attempt in 0..1) {
                    val incarnation = lock.withLock { session.resourceConfig.incarnationId }
                    val revision = Revisions.getRevisionNumber(newRevision, newTimestamp, session)[0]
                    require(oldRevision < revision) { "diffAgainst must be less than the new revision" }
                    val old = session.beginNodeReadOnlyTrx(oldRevision)
                    work.readerOpened()
                    val result = try {
                        val new = session.beginNodeReadOnlyTrx(revision)
                        work.readerOpened()
                        try {
                            if (nodeId != 0L) {
                                val selected = if (rootSide == "old") old else new
                                work.position(nodeId, selected)
                                selected.moveToOrNotFound(nodeId)
                            }
                            val source = DiffReadSource.select(session.resourceConfig, database, resource,
                                incarnation, oldRevision, revision, accumulationLimit, work)
                            val output = ResponseOutput()
                            DiffReadSerializer(
                                old, new, database, resource, nodeId, rootSide == "old",
                                first ?: -1, firstOld, last ?: -1, lastOld,
                                maxLevel, budget, runMin, pretty, output, work, source?.candidates
                            ).serialize()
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
        private val REFUSED = arrayOf(
            "query", "maxChildren", "numberOfNodes", "nextTopLevelNodes",
            "start-revision", "end-revision", "start-revision-timestamp", "end-revision-timestamp"
        )
        private val DIFF_ONLY = arrayOf("rootSide", "lastChildKey", "lastChildSide", "changeBudget", "runMin")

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
