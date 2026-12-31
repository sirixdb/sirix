package io.sirix.rest.crud.json

import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.RoutingContext
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.json.JsonNodeReadOnlyTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.rest.crud.PermissionCheckingQuery
import io.sirix.rest.crud.QuerySerializer
import io.sirix.rest.crud.queryBody
import io.sirix.rest.crud.QuerySnapshot
import io.sirix.rest.crud.xml.XmlSessionDBStore
import io.sirix.query.SirixCompileChain
import io.sirix.query.function.sdb.explain.QueryPlanSerializer
import io.sirix.service.json.serialize.JsonRecordSerializer
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.query.JsonDBSerializer
import io.sirix.rest.crud.AbstractGetHandler
import io.sirix.rest.crud.DiffReadObservers
import io.sirix.service.json.serialize.DiffReadWork
import io.sirix.rest.crud.OutputWrapper
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.JsonDBCollection
import io.sirix.query.json.JsonDBCollectionImpl
import io.sirix.query.json.JsonItemFactory
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.brackit.query.compiler.CompileChain
import java.io.ByteArrayOutputStream
import java.nio.file.Path

class JsonGet(location: Path, private val keycloak: OAuth2Auth, private val authz: AuthorizationProvider) :
    AbstractGetHandler<JsonResourceSession, JsonDBCollection, JsonNodeReadOnlyTrx>(location, authz) {

    override fun executeQueryAndSerialize(
        routingContext: RoutingContext,
        xmlDBStore: XmlSessionDBStore,
        jsonDBStore: JsonSessionDBStore,
        out: OutputWrapper,
        startResultSeqIndex: Long?,
        query: String,
        queryCtx: SirixQueryContext,
        endResultSeqIndex: Long?,
        manager: JsonResourceSession?,
        revisionNumber: IntArray?
    ): Buffer {
        val stringBuilder = (out as OutputWrapper.StringBuilderWrapper).sb

        val jsonBody = queryBody(routingContext)
        val includeNodeIdentity = routingContext.queryParam("nodeIdentity").firstOrNull()?.toBoolean()
            ?: (jsonBody?.getValue("nodeIdentity") == true)
        val includePlan = routingContext.queryParam("plan").firstOrNull()?.toBoolean()
            ?: jsonBody?.getBoolean("plan")
            ?: false
        val planStageStr = routingContext.queryParam("planStage").firstOrNull()
            ?: jsonBody?.getString("planStage")
            ?: "optimized"

        val plan = createCompileChain(routingContext, query, manager, revisionNumber, xmlDBStore, jsonDBStore)
            .use { sirixCompileChain ->
            val user = routingContext.get<User>("user")!!
            if (startResultSeqIndex == null) {
                val serializer = JsonDBSerializer(stringBuilder, false, includeNodeIdentity)
                PermissionCheckingQuery(sirixCompileChain, query, keycloak, user, authz)
                    .prettyPrint().serialize(queryCtx, serializer)
            } else {
                val more = QuerySerializer.serializePaginated(
                    sirixCompileChain,
                    query,
                    queryCtx,
                    startResultSeqIndex,
                    endResultSeqIndex,
                    keycloak,
                    authz,
                    user,
                    JsonDBSerializer(stringBuilder, true, includeNodeIdentity)
                ) { serializer, startItem -> serializer.serialize(startItem) }
                routingContext.response().putHeader(QuerySnapshot.MORE_HEADER, more.toString())
            }
            if (includePlan) planOf(sirixCompileChain, planStageStr.lowercase()) else null
        }

        routingContext.response().setStatusCode(200)
            .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")

        if (!includePlan) {
            return Buffer.buffer(stringBuilder.toString())
        }
        return Buffer.buffer("{\"results\":").appendString(stringBuilder.toString())
            .appendString(",\"plan\":").appendString(plan ?: "null").appendString("}")
    }

    /** The plan [chain] compiled the query to, as JSON, at the [stage] a request names in lower case. */
    private fun planOf(chain: SirixCompileChain, stage: String): String? {
        if (stage != "candidates") {
            return chain.getPlanAsJSON(
                when (stage) {
                    "parsed" -> CompileChain.PlanStage.PARSED
                    "both" -> CompileChain.PlanStage.BOTH
                    else -> CompileChain.PlanStage.OPTIMIZED
                }
            )
        }
        // The parsed and the optimized plan with every candidate of the Mesh.
        val optimizedAST = chain.optimizedAST ?: return null
        val mesh = chain.mesh
        val plan = StringBuilder(8192).append("{\"parsed\": ")
        val parsedAST = chain.parsedAST
        plan.append(if (parsedAST != null) QueryPlanSerializer.serialize(parsedAST) else "null")
            .append(", \"optimized\": ").append(QueryPlanSerializer.serialize(optimizedAST))
            .append(", \"candidates\": ")
        if (mesh != null && mesh.classCount() > 0) {
            plan.append(QueryPlanSerializer.serializeWithCandidates(optimizedAST, mesh))
        } else {
            plan.append("{\"chosenPlan\": null, \"candidates\": []}")
        }
        return plan.append("}").toString()
    }

    /**
     * Compile chain for [query]: session-bound — analytical projection/scan serving at the
     * request's resolved revision — when the request is resource-scoped AND the serving gate
     * proves the query targets only that resource; the plain store-backed chain otherwise.
     * Any wiring problem falls back to the plain chain: the generic pipeline is always
     * correct, so a refusal can only cost performance, never correctness.
     */
    private fun createCompileChain(
        routingContext: RoutingContext,
        query: String,
        manager: JsonResourceSession?,
        revisionNumber: IntArray?,
        xmlDBStore: XmlSessionDBStore,
        jsonDBStore: JsonSessionDBStore
    ): SirixCompileChain {
        if (manager != null && revisionNumber != null && revisionNumber.isNotEmpty()) {
            try {
                // A nodeId-scoped request binds the context item to a SUBTREE; the
                // vectorized executor serves whole-resource projections and never reads
                // the bound context item, so wiring it would answer subtree queries with
                // whole-resource numbers. Refuse — the plain chain stays exact.
                if (routingContext.queryParam("nodeId").isNotEmpty()) {
                    return SirixCompileChain.createWithNodeAndJsonStore(xmlDBStore, jsonDBStore)
                }
                val databaseName = routingContext.pathParam("database")
                val resourceName = routingContext.pathParam("resource")
                if (databaseName != null && resourceName != null) {
                    val revision = revisionNumber[0]
                    // Only a context-item-only query needs this chain: it names no jn:doc, so no
                    // other executor can serve it, and proving that resolves no revision - and so
                    // records no pin for a resource the query never selects (REST-403).
                    // A query that does name jn:doc('database','resource') without a revision makes
                    // an implicit selection, which the store's own executor serves at the revision
                    // it resolves - the most recent one, or the one a snapshot pins (QRY-801).
                    if (revision >= 1 && VectorizedServingGate.targetsOnlyResource(
                            query, databaseName, resourceName, requireContextItemOnly = true
                        )
                    ) {
                        return SirixCompileChain.createWithNodeAndJsonStore(
                            xmlDBStore, jsonDBStore, manager, revision
                        )
                    }
                }
            } catch (e: RuntimeException) {
                // Fall through to the plain chain — never fail the request over an
                // analytical fast-path wiring problem.
            }
        }
        return SirixCompileChain.createWithNodeAndJsonStore(xmlDBStore, jsonDBStore)
    }

    override fun getSerializedBody(
        manager: JsonResourceSession,
        revisions: IntArray,
        nodeId: Long?,
        ctx: RoutingContext
    ): Buffer {
        val shape = JsonReadShape.of(ctx)
        shape.requireCursorInSubtree(manager, revisions, nodeId)

        val withMetaData: String? = ctx.queryParam("withMetaData").getOrNull(0)
        val prettyPrint: String? = ctx.queryParam("prettyPrint").getOrNull(0)

        val nextTopLevelNodes = shape.nextTopLevelNodes
        if (nextTopLevelNodes == null) {
            // Byte pipeline: the serializer emits UTF-8 straight into the stream (escape-free
            // string values bulk-copy from storage), so the body never round-trips through a
            // String before hitting the wire.
            val out = ByteArrayOutputStream()
            // A process-local registered observer may measure an actual plain read as
            // a positive control. Unobserved requests retain the original builder and
            // execute no diff code per cursor positioning.
            val observer = DiffReadObservers.lookup(ctx)?.takeIf { revisions.size == 1 && revisions[0] > 0 }
            var tracked: JsonNodeReadOnlyTrx? = null
            observer?.plainSerializationStarted()
            observer?.workerStarted()
            try {
                val serializerBuilder = if (observer == null) {
                    JsonSerializer.newBuilder(manager, out).revisions(revisions)
                } else {
                    val reader = DiffReadWork({ false }, observer)
                        .track(manager.beginNodeReadOnlyTrx(revisions[0]), DiffReadWork.Purpose.SERIALIZATION)
                    tracked = reader
                    JsonSerializer.newBuilder(reader, out)
                }

                nodeId?.let { serializerBuilder.startNodeKey(nodeId) }

                withMetaData?.let {
                    when (it) {
                        "nodeKeyAndChildCount" -> serializerBuilder.withNodeKeyAndChildCountMetaData(true)
                        "nodeKey" -> serializerBuilder.withNodeKeyMetaData(true)
                        else -> serializerBuilder.withMetaData(true)
                    }
                }

                shape.maxLevel?.let { serializerBuilder.maxLevel(it) }

                shape.maxChildren?.let { serializerBuilder.maxChildren(it) }

                if (prettyPrint != null) {
                    serializerBuilder.prettyPrint()
                }

                shape.numberOfNodes?.let { serializerBuilder.numberOfNodes(it) }

                val serializer = serializerBuilder.build()

                return JsonSerializeHelper().serialize(serializer, out, ctx, manager, revisions)
            } finally {
                tracked?.close()
                observer?.workerFinished()
            }
        } else {
            // Byte pipeline (like the non-paginated branch): the record serializer and its inner
            // per-record serializers share one UTF-8 sink straight into the stream.
            val out = ByteArrayOutputStream()
            val serializerBuilder =
                JsonRecordSerializer.newBuilder(manager, nextTopLevelNodes, out).revisions(revisions)

            nodeId?.let { serializerBuilder.rootNodeKey(it) }

            shape.startNodeKey?.let { serializerBuilder.startNodeKey(it) }

            withMetaData?.let {
                when (it) {
                    "nodeKeyAndChildCount" -> serializerBuilder.withNodeKeyAndChildCountMetaData(true)
                    "nodeKey" -> serializerBuilder.withNodeKeyMetaData(true)
                    else -> serializerBuilder.withMetaData(true)
                }
            }

            shape.maxLevel?.let { serializerBuilder.maxLevel(it) }

            shape.maxChildren?.let { serializerBuilder.maxChildren(it) }

            if (prettyPrint != null) {
                serializerBuilder.prettyPrint()
            }

            shape.numberOfNodes?.let { serializerBuilder.numberOfNodes(it) }

            val serializer = serializerBuilder.build()

            return JsonSerializeHelper().serialize(serializer, out, ctx, manager, revisions)
        }
    }

    override val format = DatabaseType.JSON

    override fun openDatabase(dbFile: Path): Database<JsonResourceSession> {
        return Databases.openJsonDatabase(dbFile)
    }

    override suspend fun getDBCollection(
        databaseName: String?,
        database: Database<JsonResourceSession>
    ): JsonDBCollection {
        return JsonDBCollectionImpl(databaseName, database)
    }

    override fun handleQueryExtra(
        rtx: JsonNodeReadOnlyTrx,
        dbCollection: JsonDBCollection,
        queryContext: SirixQueryContext,
        jsonSessionDBStore: JsonSessionDBStore
    ) {
        queryContext.contextItem = JsonItemFactory.INSTANCE.getSequence(rtx, dbCollection)
        dbCollection.setJsonDBStore(jsonSessionDBStore)
        jsonSessionDBStore.addDatabase(dbCollection, dbCollection.database)
    }

    override fun createOutputStream(): OutputWrapper = OutputWrapper.StringBuilderWrapper(StringBuilder())
}
