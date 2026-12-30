package io.sirix.rest.crud.xml

import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.sirix.access.Databases
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.rest.crud.AbstractCreateHandler.Companion.dropsWhitespaceOnlyText
import io.sirix.rest.crud.AbstractUpdateHandler
import io.sirix.rest.crud.Revisions
import io.sirix.rest.crud.SirixDBUser
import io.sirix.rest.crud.checkWritePrecondition
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.service.xml.shredder.XmlShredder
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.nio.file.Path
import java.time.Instant
import java.util.*
import javax.xml.stream.XMLEventReader
import io.sirix.rest.crud.moveToOrNotFound

enum class XmlInsertionMode {
    ASFIRSTCHILD {
        override fun insert(
            wtx: XmlNodeTrx, xmlReader: XMLEventReader, commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertSubtreeAsFirstChild(xmlReader)
        }
    },
    ASRIGHTSIBLING {
        override fun insert(
            wtx: XmlNodeTrx, xmlReader: XMLEventReader, commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertSubtreeAsRightSibling(xmlReader)
        }
    },
    ASLEFTSIBLING {
        override fun insert(
            wtx: XmlNodeTrx, xmlReader: XMLEventReader, commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            wtx.insertSubtreeAsLeftSibling(xmlReader)
        }
    },
    REPLACE {
        override fun insert(
            wtx: XmlNodeTrx, xmlReader: XMLEventReader, commitMessage: String?,
            commitTimestamp: Instant?
        ) {
            // Unlike the subtree inserts, replaceNode stages the replacement and commits nothing.
            wtx.replaceNode(xmlReader)
            wtx.commit(commitMessage, commitTimestamp)
        }
    };

    abstract fun insert(
        wtx: XmlNodeTrx, xmlReader: XMLEventReader, commitMessage: String?,
        commitTimestamp: Instant?
    )

    companion object {
        fun getInsertionModeByName(name: String) = valueOf(name.uppercase(Locale.getDefault()))
    }
}

class XmlUpdate(location: Path) : AbstractUpdateHandler(location) {

    override suspend fun update(
        databaseName: String, resPathName: String, nodeId: Long?, insertionMode: String?,
        document: Buffer, ctx: RoutingContext
    ) {
        val vertxContext = ctx.vertx().orCreateContext

        vertxContext.executeBlocking {
            val sirixDBUser = SirixDBUser.create(ctx)
            val dbFile = location.resolve(databaseName)

            var body: Buffer? = null

            val database = Databases.openXmlDatabase(dbFile, sirixDBUser)

            database.use {
                val manager = database.beginResourceSession(resPathName)

                manager.use {
                    val commitMessage = ctx.queryParam("commitMessage").getOrNull(0)
                    val commitTimestamp = getCommitTimestamp(ctx)
                    val dropWhitespaceOnlyText = dropsWhitespaceOnlyText(ctx)

                    // An unknown insertion mode is refused before the writer is admitted; none at
                    // all replaces the addressed node.
                    val mode = if (insertionMode == null) {
                        XmlInsertionMode.REPLACE
                    } else {
                        XmlInsertionMode.getInsertionModeByName(insertionMode)
                    }
                    val wtx = manager.beginNodeTrx()
                    // The head this writer published: it appends at the head, so once it has
                    // committed, the revision it is based on is the one it published.
                    var revision = -1
                    val maxNodeKey = wtx.use {
                        // REST-204: after writer admission, before any mutation. A supplied
                        // precondition is evaluated first, so a node that no longer exists answers
                        // 412; without one the absent node keeps its 404.
                        checkWritePrecondition(ctx.request(), wtx, writeTarget(wtx, nodeId, mode.name))
                        if (nodeId != null) {
                            wtx.moveToOrNotFound(nodeId)
                        }

                        if (wtx.isDocumentRoot && wtx.hasFirstChild())
                            wtx.moveToFirstChild()

                        // The document itself says how its bytes are decoded (JAPI-313).
                        val content = XmlShredder.createStreamReader(ByteArrayInputStream(document.bytes))
                        val xmlReader =
                            if (dropWhitespaceOnlyText) XmlShredder.dropWhitespaceOnlyText(content) else content

                        mode.insert(wtx, xmlReader, commitMessage, commitTimestamp)

                        revision = wtx.revisionNumber - 1
                        wtx.maxNodeKey
                    }

                    if (maxNodeKey <= MAX_ECHOED_NODE_KEY) {
                        val out = ByteArrayOutputStream()
                        val serializerBuilder = XmlSerializer.XmlSerializerBuilder(manager, out, revision)

                        val serializer = serializerBuilder.buildAnswer(ctx)

                        // The serializer reads the revision this update published.
                        body = XmlSerializeHelper().serializeXml(serializer, out, ctx, manager, intArrayOf(revision))
                    }
                    putPublishedToken(ctx, manager.resourceConfig, revision)
                }
            }
            if (body != null) {
                ctx.response().end(body)
            } else {
                ctx.response().end()
            }
        }.coAwait()
    }
}
