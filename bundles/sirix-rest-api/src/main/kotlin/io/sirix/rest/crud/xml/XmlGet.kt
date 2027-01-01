package io.sirix.rest.crud.xml

import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.RoutingContext
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.xml.XmlNodeReadOnlyTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.rest.crud.PermissionCheckingQuery
import io.sirix.rest.crud.QuerySerializer
import io.sirix.rest.crud.QuerySnapshot
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.XmlDBSerializer
import io.sirix.rest.crud.AbstractGetHandler
import io.sirix.rest.crud.OutputWrapper
import io.sirix.rest.crud.requireLongParam
import io.sirix.query.node.XmlDBCollection
import io.sirix.query.node.XmlDBCollectionImpl
import io.sirix.query.node.XmlDBNode
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.charset.StandardCharsets
import java.nio.file.Path

/**
 * The depth bound of an XML read, the one numeric parameter that shapes its body, read alike by GET
 * and HEAD.
 *
 * @throws IllegalArgumentException (400) naming `maxLevel` if it is not a decimal integer
 */
internal fun maxLevelOf(ctx: RoutingContext): Long? =
    ctx.queryParam("maxLevel").getOrNull(0)?.let { requireLongParam("maxLevel", it) }

class XmlGet(private val location: Path, private val keycloak: OAuth2Auth, private val authz: AuthorizationProvider) :
    AbstractGetHandler<XmlResourceSession, XmlDBCollection, XmlNodeReadOnlyTrx>(location, authz) {
//    override suspend fun xquery(
//        manager: XmlResourceSession?,
//        dbCollection: XmlDBCollection?,
//        nodeId: String?,
//        revisionNumber: IntArray?, query: String, routingContext: RoutingContext, vertxContext: Context,
//        user: User, startResultSeqIndex: Long?, endResultSeqIndex: Long?, jsonBody: JsonObject?
//    ): String? {
//        return vertxContext.executeBlocking { promise: Promise<String> ->
//            // Initialize queryResource context and store.
//            val jsonDBStore = JsonSessionDBStore(
//                routingContext,
//                BasicJsonDBStore.newBuilder().storeDeweyIds(true).build(),
//                user,
//                authz
//            )
//            val xmlDBStore =
//                XmlSessionDBStore(routingContext, BasicXmlDBStore.newBuilder().storeDeweyIds(true).build(), user, authz)
//
//            val commitMessage = routingContext.queryParam("commitMessage").getOrElse(0) {
//                jsonBody?.getString("commitMessage")
//            }
//            val commitTimestampAsString = routingContext.queryParam("commitTimestamp").getOrElse(0) {
//                jsonBody?.getString("commitTimestamp")
//            }
//            val commitTimestamp = if (commitTimestampAsString == null) {
//                null
//            } else {
//                Revisions.parseRevisionTimestamp(commitTimestampAsString).toInstant()
//            }
//
//            val queryCtx = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(
//                xmlDBStore,
//                jsonDBStore,
//                SirixQueryContext.CommitStrategy.AUTO,
//                commitMessage,
//                commitTimestamp
//            )
//
//            var body: String?
//
//            queryCtx.use {
//                if (manager != null && dbCollection != null && revisionNumber != null) {
//                    val rtx = manager.beginNodeReadOnlyTrx(revisionNumber[0])
//
//                    rtx.use {
//                        if (nodeId == null) {
//                            rtx.moveToFirstChild()
//                        } else {
//                            rtx.moveTo(nodeId.toLong())
//                        }
//
//                        handleQueryExtra(rtx, dbCollection, queryCtx, jsonDBStore)
//
//                        body = query(
//                            xmlDBStore,
//                            jsonDBStore,
//                            startResultSeqIndex,
//                            query,
//                            queryCtx,
//                            endResultSeqIndex,
//                            routingContext
//                        )
//                    }
//
//                } else {
//                    body = query(
//                        xmlDBStore,
//                        jsonDBStore,
//                        startResultSeqIndex,
//                        query,
//                        queryCtx,
//                        endResultSeqIndex,
//                        routingContext
//                    )
//                }
//            }
//
//            promise.complete(body)
//        }.await()
//    }

    override fun executeQueryAndSerialize(
        routingContext: RoutingContext,
        xmlDBStore: XmlSessionDBStore,
        jsonDBStore: JsonSessionDBStore,
        out: OutputWrapper,
        startResultSeqIndex: Long?,
        query: String,
        queryCtx: SirixQueryContext,
        endResultSeqIndex: Long?,
        manager: XmlResourceSession?,
        revisionNumber: IntArray?
    ): Buffer {
        val byteArrayOutputStream = (out as OutputWrapper.ByteArrayOutputStreamWrapper).baos
        // UTF-8 explicitly: the bytes go on the wire as-is now, and a bare PrintStream encodes
        // with the PLATFORM charset.
        PrintStream(byteArrayOutputStream, false, StandardCharsets.UTF_8).use { printStream ->
            SirixCompileChain.createWithNodeAndJsonStore(xmlDBStore, jsonDBStore).use { sirixCompileChain ->
                try {
                    if (startResultSeqIndex == null) {
                        PermissionCheckingQuery(
                            sirixCompileChain, query, keycloak, routingContext.get("user")!!, authz
                        ).prettyPrint().serialize(queryCtx, XmlDBSerializer(printStream, true, true))
                    } else {
                        val more = QuerySerializer.serializePaginated(
                            sirixCompileChain,
                            query,
                            queryCtx,
                            startResultSeqIndex,
                            endResultSeqIndex,
                            keycloak,
                            authz,
                            routingContext.get("user")!!,
                            XmlDBSerializer(printStream, true, true),
                        ) { serializer, startItem -> serializer.serialize(startItem) }
                        routingContext.response().putHeader(QuerySnapshot.MORE_HEADER, more.toString())
                    }
                } catch (failure: Throwable) {
                    // REST-227: the chain closes the stores next, and the JSON store commits what it finds open.
                    jsonDBStore.rollbackWriters(failure)
                    throw failure
                }
            }
        }
        routingContext.response().setStatusCode(200)
            .putHeader(HttpHeaders.CONTENT_TYPE, "application/xml")
        // Wrap the UTF-8 bytes directly — the previous toString() decoded them with the
        // PLATFORM charset before Vert.x re-encoded to UTF-8.
        return Buffer.buffer(byteArrayOutputStream.toByteArray())
    }

    override fun getSerializedBody(
        manager: XmlResourceSession, revisions: IntArray, nodeId: Long?, ctx: RoutingContext
    ): Buffer {
        val out = ByteArrayOutputStream()
        val serializerBuilder = XmlSerializer.XmlSerializerBuilder(manager, out).revisions(revisions)
        nodeId?.let { serializerBuilder.startNodeKey(nodeId) }
        maxLevelOf(ctx)?.let { serializerBuilder.maxLevel(it) }
        ctx.queryParam("withMetaData").firstOrNull()?.let { mode ->
            if (mode != "false" && mode != "nodeKey" && mode != "nodeKeyAndChildCount") serializerBuilder.emitMetaData()
        }
        val serializer = serializerBuilder.emitIDs().emitRESTful().emitRESTSequence().prettyPrint().build()
        return XmlSerializeHelper().serializeXml(serializer, out, ctx, manager, revisions)
    }

    override fun handleQueryExtra(
        rtx: XmlNodeReadOnlyTrx,
        dbCollection: XmlDBCollection,
        queryContext: SirixQueryContext,
        jsonSessionDBStore: JsonSessionDBStore
    ) {
        val dbNode = XmlDBNode(rtx, dbCollection)
        queryContext.contextItem = dbNode
    }

    override fun openDatabase(dbFile: Path): Database<XmlResourceSession> {
        return Databases.openXmlDatabase(dbFile)
    }

    override suspend fun getDBCollection(
        databaseName: String?, database: Database<XmlResourceSession>
    ): XmlDBCollection {
        return XmlDBCollectionImpl(databaseName, database)
    }

    override fun createOutputStream(): OutputWrapper =
        OutputWrapper.ByteArrayOutputStreamWrapper(ByteArrayOutputStream())
}