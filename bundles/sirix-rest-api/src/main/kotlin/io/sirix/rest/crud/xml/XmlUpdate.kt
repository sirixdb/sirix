package io.sirix.rest.crud.xml

import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.sirix.access.Databases
import io.sirix.access.trx.node.CommittedWriter
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.rest.crud.AbstractCreateHandler.Companion.xmlLoadOptions
import io.sirix.rest.crud.AbstractUpdateHandler
import io.sirix.rest.crud.SirixDBUser
import io.sirix.rest.crud.beginSessionOrNotFound
import io.sirix.rest.crud.openDatabaseOrNotFound
import io.sirix.rest.crud.stageAt
import io.sirix.rest.crud.checkWritePrecondition
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.service.xml.shredder.XmlShredder
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.nio.file.Path
import java.time.Instant
import java.util.Locale
import javax.xml.stream.XMLEventReader
import io.sirix.rest.crud.moveToOrNotFound

/**
 * The insertion modes of an XML update. A mode only stages its change; [insert] is the one place that
 * commits, so no mode can publish a revision without the commit metadata of the request (REST-223).
 *
 * @property parameter the value of the parameter `insert`, as the description of the API writes it
 */
enum class XmlInsertionMode(val parameter: String) {
    ASFIRSTCHILD("asFirstChild") {
        override fun stage(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.insertSubtreeAsFirstChild(xmlReader, XmlNodeTrx.Commit.No)
        }
    },
    ASRIGHTSIBLING("asRightSibling") {
        override fun stage(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.insertSubtreeAsRightSibling(xmlReader, XmlNodeTrx.Commit.No)
        }
    },
    ASLEFTSIBLING("asLeftSibling") {
        override fun stage(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.insertSubtreeAsLeftSibling(xmlReader, XmlNodeTrx.Commit.No)
        }
    },
    REPLACE("replace") {
        override fun stage(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.replaceNode(xmlReader)
        }
    };

    /** Applies the change at the cursor and commits nothing. */
    protected abstract fun stage(wtx: XmlNodeTrx, xmlReader: XMLEventReader)

    /** Applies the change at the cursor and publishes it as one revision. */
    fun insert(wtx: XmlNodeTrx, xmlReader: XMLEventReader, commitMessage: String?, commitTimestamp: Instant?) {
        stageAt(wtx, parameter) { stage(wtx, xmlReader) }
        wtx.commit(commitMessage, commitTimestamp)
    }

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

            val database = openDatabaseOrNotFound(dbFile) { Databases.openXmlDatabase(dbFile, sirixDBUser) }

            database.use {
                val manager = database.beginSessionOrNotFound(resPathName)

                manager.use {
                    val commitMessage = ctx.queryParam("commitMessage").getOrNull(0)
                    val commitTimestamp = getCommitTimestamp(ctx, manager.resourceConfig)
                    val xmlOptions = xmlLoadOptions(ctx)

                    // An unknown insertion mode is refused before the writer is admitted; none at
                    // all replaces the addressed node.
                    val mode = if (insertionMode == null) {
                        XmlInsertionMode.REPLACE
                    } else {
                        XmlInsertionMode.getInsertionModeByName(insertionMode)
                    }
                    val wtx = manager.beginNodeTrx()
                    // The head this writer published.
                    var revision = -1
                    val maxNodeKey = wtx.use {
                        // REST-204: after writer admission, before any mutation. A supplied
                        // precondition is evaluated first, so a node that no longer exists answers
                        // 412; without one the absent node keeps its 404.
                        checkWritePrecondition(ctx.request(), wtx, writeTarget(wtx, nodeId, mode.name))
                        moveToTarget(wtx, nodeId)

                        // The document itself says how its bytes are decoded (JAPI-318).
                        val xmlReader = XmlShredder.createStreamReader(ByteArrayInputStream(document.bytes), xmlOptions)

                        mode.insert(wtx, xmlReader, commitMessage, commitTimestamp)

                        val maxNodeKey = wtx.maxNodeKey
                        // TXN-307: the insertion is committed, so a close that fails does not fail the request.
                        revision = CommittedWriter.close(wtx)
                        maxNodeKey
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

    /**
     * Moves to the node to update: the addressed one. For the document root and without an address that is the
     * root element, or the first node of a document that has none (REST-223).
     *
     * @throws IllegalArgumentException (400) for an attribute or a namespace. The subtree inserts leave
     *   such a target unchanged without an error, which would publish a revision that contains no change.
     */
    private fun moveToTarget(wtx: XmlNodeTrx, nodeId: Long?) {
        if (nodeId != null) {
            wtx.moveToOrNotFound(nodeId)
        }
        require(!wtx.isAttribute && !wtx.isNamespace) {
            "nodeId $nodeId is an attribute or a namespace: nothing can be inserted at it or replace it"
        }
        if (wtx.isDocumentRoot && wtx.hasFirstChild()) {
            wtx.moveToFirstChild()
            val firstChild = wtx.nodeKey
            while (!wtx.isElement) {
                if (!wtx.moveToRightSibling()) {
                    wtx.moveTo(firstChild)
                    return
                }
            }
        }
    }
}
