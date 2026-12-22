package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.ResourceAccessScope
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.ResourceSession
import io.sirix.query.ImplicitRevisionResolver
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.rest.crud.xml.XmlSessionDBStore
import io.vertx.core.Context
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.ByteArrayOutputStream
import java.nio.file.Path
import java.util.concurrent.Callable

abstract class AbstractGetHandler<T : ResourceSession<*, *>,
        W : AutoCloseable, R : NodeCursor>(
    private val location: Path,
    private val authz: AuthorizationProvider
) {
    suspend fun handle(ctx: RoutingContext): Route {
        val context = ctx.vertx().orCreateContext
        val databaseName: String = ctx.pathParam("database")!!
        val resource: String = ctx.pathParam("resource")!!

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resource, "resource")

        val jsonBody = ctx.body().asJsonObject()
        val query: String? = ctx.queryParam("query").getOrElse(0) {
            jsonBody?.getString("query")
        }
        // Database open + resource-session open + revision(-timestamp) resolution are blocking
        // I/O (file reads, uber-page load, per-revision lookups). Run the whole request on a
        // worker pool — previously this ran on the Vert.x event loop (only the query evaluation
        // and serialization inside already offload via executeBlocking), so cold session opens
        // stalled the loop and queued every concurrent request on it.
        withContext(Dispatchers.IO) {
            get(databaseName, ctx, resource, query, context, ctx.get<User>("user")!!, jsonBody)
        }
        return ctx.currentRoute()!!
    }

    suspend fun get(
        databaseName: String, ctx: RoutingContext, resource: String?, query: String?,
        vertxContext: Context, user: User, jsonBody: JsonObject?
    ) {
        val revision: String? = ctx.queryParam("revision").getOrNull(0)
        val revisionTimestamp: String? = ctx.queryParam("revision-timestamp").getOrNull(0)
        val startRevision: String? = ctx.queryParam("start-revision").getOrNull(0)
        val endRevision: String? = ctx.queryParam("end-revision").getOrNull(0)
        val startRevisionTimestamp: String? = ctx.queryParam("start-revision-timestamp").getOrNull(0)
        val endRevisionTimestamp: String? = ctx.queryParam("end-revision-timestamp").getOrNull(0)

        // REST-203: parse before any I/O. A malformed nodeId is a 400; it must never be read as
        // "absent" (toLongOrNull) and answered with the whole resource.
        val nodeId: Long? = ctx.queryParam("nodeId").getOrNull(0)?.let { requireLongParam("nodeId", it) }

        var body: Buffer?

        if (!query.isNullOrEmpty()) {
            // REST-212: a malformed precondition is refused from the request alone, before any storage
            // access. A well-formed one is evaluated when the query first writes to this resource.
            IfMatchHeader.of(ctx.request())
        }
        val snapshot = if (query.isNullOrEmpty()) null else snapshotOf(ctx, jsonBody)
        val databasePath = location.resolve(databaseName)
        snapshot?.requireRecordedDatabaseExists(databaseName, Databases.existsDatabase(databasePath))

        val database = openDatabase(databasePath)

        database.use {
            snapshot?.requireRecordedResourcesExist(database)
            val manager = database.beginResourceSession(resource)

            manager.use {
                body = if (!query.isNullOrEmpty()) {
                    // The outer database scope owns this collection's database; xquery closes its stores.
                    val dbCollection = getDBCollection(databaseName, database)
                    val revisionNumber = Revisions.getRevisionNumber(revision, revisionTimestamp, manager)
                    xquery(
                        manager, dbCollection, nodeId, revisionNumber, query, ctx, vertxContext, user, jsonBody,
                        snapshot, contextRevisionImplicit = revision == null && revisionTimestamp == null
                    )
                } else {
                    val revisions: IntArray =
                        Revisions.getRevisionsToSerialize(
                            startRevision, endRevision, startRevisionTimestamp,
                            endRevisionTimestamp, manager, revision, revisionTimestamp
                        )

                    serializeResource(manager, revisions, nodeId, ctx, vertxContext)
                }
            }
        }

        if (body != null) {
            ctx.response().end(body)
        } else {
            ctx.response().end()
        }
    }

    /**
     * Evaluates [query] and serializes its result, for the global and the resource-scoped query
     * routes alike.
     *
     * The result window is read here, and only here: both routes pass through this function, so one
     * reader is what keeps them from disagreeing about whether a request is windowed — the
     * resource-scoped route used to ignore a window sent in the JSON body, which silently discarded
     * the window and skipped the REST-219 refusal. The query string wins over the body, as it does
     * for `query` and `commitMessage`.
     */
    suspend fun xquery(
        manager: T?,
        dbCollection: W?,
        nodeId: Long?,
        revisionNumber: IntArray?, query: String, routingContext: RoutingContext, vertxContext: Context,
        user: User, jsonBody: JsonObject?, snapshot: QuerySnapshot?,
        contextRevisionImplicit: Boolean = false
    ): Buffer? {
        val startResultSeqIndex = resultWindowBound("startResultSeqIndex", routingContext, jsonBody)
        val endResultSeqIndex = resultWindowBound("endResultSeqIndex", routingContext, jsonBody)
        // REST-403: without revision or revision-timestamp the context item is an implicit
        // selection and reads the pinned revision. An explicit one is served as without a
        // snapshot, so it must not resolve - and thereby record - a pin for its resource.
        val contextRevision = if (snapshot != null && manager != null && revisionNumber != null &&
            contextRevisionImplicit
        ) {
            intArrayOf(snapshot.revisionFor(manager))
        } else {
            revisionNumber
        }

        // ordered = false: the default (ordered = true) runs every blocking task of this verticle
        // context strictly serially server-wide, so one slow query stalled ALL concurrent requests.
        // Updating queries (CommitStrategy.AUTO) stay safe — per-resource exclusivity is enforced
        // by sirix's single-writer lock, and HTTP never guaranteed cross-request ordering anyway.
        return vertxContext.executeBlocking(Callable {
            // REST-219: a window is served by evaluating the query again for every page, so the
            // request must not mutate. The stores carry the marker, and every mutating function
            // asks them before it takes effect.
            // REST-404: a snapshot reads the database as of an earlier instant and is accepted only
            // with a window, so the same marker refuses a mutating query under one.
            val mutationRefused = startResultSeqIndex != null
            // QRY-801 / REST-403: the stores resolve every revision a query does not name, so the
            // snapshot is their resolver. Without one they keep the most-recent-revision default.
            val jsonStore = BasicJsonDBStore.newBuilder().location(location).storeDeweyIds(true)
            val xmlStore = BasicXmlDBStore.newBuilder().location(location).storeDeweyIds(true)
            if (snapshot != null) {
                val pinnedRevisions = ImplicitRevisionResolver(snapshot::revisionFor)
                jsonStore.implicitRevisions(pinnedRevisions)
                xmlStore.implicitRevisions(pinnedRevisions)
            }
            // Initialize queryResource context and store.
            val jsonDBStore = JsonSessionDBStore(
                routingContext,
                jsonStore.build(),
                user,
                authz,
                mutationRefused,
                snapshot
            )
            val xmlDBStore =
                XmlSessionDBStore(
                    routingContext,
                    xmlStore.build(),
                    user,
                    authz,
                    mutationRefused,
                    snapshot
                )

            val commitMessage = routingContext.queryParam("commitMessage").getOrElse(0) {
                jsonBody?.getString("commitMessage")
            }
            val commitTimestampAsString = routingContext.queryParam("commitTimestamp").getOrElse(0) {
                jsonBody?.getString("commitTimestamp")
            }
            val commitTimestamp = if (commitTimestampAsString == null) {
                null
            } else {
                Revisions.parseRevisionTimestamp(commitTimestampAsString).toInstant()
            }
            val queryCtx = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(
                xmlDBStore,
                jsonDBStore,
                SirixQueryContext.CommitStrategy.AUTO,
                commitMessage,
                commitTimestamp
            )
            // REST-212: the engine asks this policy before every write the query performs.
            val writePolicy = QueryWritePolicy(routingContext.request(), manager)
            var body: Buffer? = null
            queryCtx.use {
                if (manager != null && dbCollection != null && contextRevision != null) {
                    @Suppress("UNCHECKED_CAST") val rtx =
                        openingPinned(snapshot) { manager.beginNodeReadOnlyTrx(contextRevision[0]) } as R

                    rtx.use {
                        bindQueryContext(
                            rtx, nodeId, manager, dbCollection, queryCtx, jsonDBStore,
                            snapshot != null && contextRevisionImplicit && contextRevision[0] == 0
                        )

                        body = evaluating(writePolicy, snapshot) {
                            executeQueryAndSerialize(
                                routingContext,
                                xmlDBStore,
                                jsonDBStore,
                                createOutputStream(),
                                startResultSeqIndex,
                                query,
                                queryCtx,
                                endResultSeqIndex,
                                manager,
                                contextRevision
                            )
                        }
                    }
                } else {
                    body = evaluating(writePolicy, snapshot) {
                        executeQueryAndSerialize(
                            routingContext,
                            xmlDBStore,
                            jsonDBStore,
                            createOutputStream(),
                            startResultSeqIndex,
                            query,
                            queryCtx,
                            endResultSeqIndex,
                            null,
                            null
                        )
                    }
                }
            }
            if (snapshot != null) {
                // REST-402: after the whole result is evaluated, so the token holds every pin.
                routingContext.response().putHeader(QuerySnapshot.SNAPSHOT_HEADER, snapshot.encode())
            }
            body
        }, false).coAwait()
    }

    /**
     * REST-212 binds a precondition on a query to the resource the request path names. The
     * database-wide route names none, so a precondition there is refused rather than silently bound
     * to some resource: a client must not believe it holds a protection the server did not give.
     */
    fun requireNoQueryPrecondition(routingContext: RoutingContext) {
        val request = routingContext.request()
        require(request.getHeader(HttpHeaders.IF_MATCH) == null && request.getHeader(HttpHeaders.ETAG) == null) {
            "If-Match (or the legacy ETag request header) is not accepted on the database-wide query route, " +
                "which addresses no single resource. Send the query to the resource the precondition is about, " +
                "or send it without the header."
        }
    }

    /**
     * Evaluates and serializes a query under [policy]: the engine consults it before every write
     * the query performs, on this thread (REST-212).
     */
    private fun <V> evaluating(policy: QueryWritePolicy, snapshot: QuerySnapshot?, evaluate: () -> V): V =
        ResourceAccessScope.where(policy).call<V, RuntimeException> { openingPinned(snapshot, evaluate) }

    fun snapshotOf(routingContext: RoutingContext, jsonBody: JsonObject?): QuerySnapshot? {
        val startResultSeqIndex = resultWindowBound("startResultSeqIndex", routingContext, jsonBody)
        requireResultWindowPair(startResultSeqIndex, resultWindowBound("endResultSeqIndex", routingContext, jsonBody))
        val token = QuerySnapshot.tokenOf(routingContext, jsonBody)
        requireSnapshotResultWindow(startResultSeqIndex, token)
        return QuerySnapshot.fromRequest(token, startResultSeqIndex != null)
    }

    /**
     * Runs [open], which opens revisions a snapshot may pin: the context item and every document a
     * selection reads. Under a snapshot a revision that retention pruned answers 410 (REST-403);
     * without one the failure is served as it is for any named revision.
     */
    private fun <V> openingPinned(snapshot: QuerySnapshot?, open: () -> V): V =
        if (snapshot == null) open() else QuerySnapshot.openPinned(open)

    /**
     * The one reader of a result-window bound: the query string first, then the JSON body, as
     * `query` and `commitMessage` are read. A value that is not a decimal 64-bit integer answers
     * 400 naming the parameter (REST-203), before the query is evaluated.
     */
    private fun resultWindowBound(name: String, routingContext: RoutingContext, jsonBody: JsonObject?): Long? {
        routingContext.queryParam(name).getOrNull(0)?.let { return requireLongParam(name, it) }
        return jsonBody?.getValue(name)?.let { requireLongField(name, it) }
    }

    private fun bindQueryContext(
        rtx: R, nodeId: Long?, manager: T, dbCollection: W,
        queryCtx: SirixQueryContext, jsonDBStore: JsonSessionDBStore, contextAbsent: Boolean
    ) {
        if (nodeId == null) {
            rtx.moveToFirstChild()
        } else {
            // Refuse an unknown key before context binding or query evaluation.
            rtx.moveToOrNotFound(nodeId)
        }
        if (contextAbsent) {
            return
        }
        // REST-205: a query result is not the serialization of one revision and carries no ETag;
        // a node hash is never an entity tag.
        handleQueryExtra(rtx, dbCollection, queryCtx, jsonDBStore)
    }

    private suspend fun serializeResource(
        manager: T,
        revisions: IntArray,
        nodeId: Long?,
        ctx: RoutingContext,
        vertxContext: Context
    ): Buffer {
        // Status code and Content-Type are set by the format-specific serialize helper —
        // stamping "application/json" here would overwrite the XML helper's header.
        // ordered = false: read-only serialization, no reason to serialize it behind every
        // other blocking task on this verticle context.
        return vertxContext.executeBlocking(Callable {
            if (nodeId != null) {
                requireNodeInEveryRevision(manager, revisions, nodeId)
            }
            getSerializedBody(manager, revisions, nodeId, ctx)
        }, false).coAwait()!!
    }

    /**
     * REST-203: the serializers fall back to the document root for a start key they cannot move to,
     * so a missing node must be rejected up front, in every selected revision, before a single byte
     * or ETag is produced.
     */
    private fun requireNodeInEveryRevision(manager: T, revisions: IntArray, nodeId: Long) {
        for (revision in revisions) {
            manager.beginNodeReadOnlyTrx(revision).use { rtx -> (rtx as NodeCursor).moveToOrNotFound(nodeId) }
        }
    }

    abstract suspend fun openDatabase(dbFile: Path): Database<T>

    protected abstract suspend fun getDBCollection(databaseName: String?, database: Database<T>): W

    protected abstract fun handleQueryExtra(
        rtx: R,
        dbCollection: W,
        queryContext: SirixQueryContext,
        jsonSessionDBStore: JsonSessionDBStore
    )

    protected abstract fun createOutputStream(): OutputWrapper

    /**
     * Executes [query] and serializes the result. When the request is resource-scoped, [manager]
     * is the open resource session and [revisionNumber] the resolved revision(s) — format-specific
     * handlers may use them to wire analytical fast paths (see JsonGet); both are `null` for
     * queries without a resource context.
     */
    protected abstract fun executeQueryAndSerialize(
        routingContext: RoutingContext,
        xmlDBStore: XmlSessionDBStore,
        jsonDBStore: JsonSessionDBStore,
        out: OutputWrapper,
        startResultSeqIndex: Long?,
        query: String,
        queryCtx: SirixQueryContext,
        endResultSeqIndex: Long?,
        manager: T?,
        revisionNumber: IntArray?
    ): Buffer

    /** Serializes the resource (or a subtree of it) into a wire-ready response body. */
    protected abstract fun getSerializedBody(
        manager: T,
        revisions: IntArray,
        nodeId: Long?,
        ctx: RoutingContext
    ): Buffer

}

sealed class OutputWrapper {
    class StringBuilderWrapper(val sb: StringBuilder) : OutputWrapper()
    class ByteArrayOutputStreamWrapper(val baos: ByteArrayOutputStream) : OutputWrapper()
}


