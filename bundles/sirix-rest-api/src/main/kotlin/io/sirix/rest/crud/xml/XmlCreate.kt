package io.sirix.rest.crud.xml

import io.sirix.rest.crud.requestedSwitch
import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseType
import io.sirix.rest.crud.openDatabaseOrRefuse
import io.sirix.rest.crud.readingBody
import io.sirix.rest.crud.requireDocumentEnd
import io.vertx.core.buffer.Buffer
import io.vertx.core.file.OpenOptions
import io.vertx.ext.auth.User as VertxUser
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.coroutines.currentCoroutineContext
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.User
import io.sirix.api.Database
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.rest.crud.AbstractCreateHandler
import io.sirix.rest.crud.AbstractCreateHandler.Companion.requestedDescendantCounts
import io.sirix.rest.crud.AbstractCreateHandler.Companion.requestedHashKind
import io.sirix.rest.crud.CreatePreconditions
import io.sirix.rest.crud.ImportedResource
import io.sirix.rest.crud.requestedCommitTimestamp
import io.sirix.rest.crud.SirixDBUser
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.service.xml.shredder.XmlShredder
import java.io.ByteArrayOutputStream
import java.io.FileInputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import javax.xml.stream.XMLEventReader


class XmlCreate(
    location: Path
) : AbstractCreateHandler<XmlResourceSession>(location) {
    override suspend fun insertResource(
        dbFile: Path, resPathName: String,
        ctx: RoutingContext
    ) {
        ctx.request().pause()
        val requestContext = currentCoroutineContext()
        withContext(Dispatchers.IO) {
            var body: Buffer? = null
            var created = false
            val sirixDBUser = SirixDBUser.create(ctx)
            openDatabaseOrRefuse(dbFile, DatabaseType.XML, HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE) {
                Databases.openXmlDatabase(dbFile, sirixDBUser)
            }.use { database ->
                val hashKind = requestedHashKind(ctx)
                val descendantCounts = requestedDescendantCounts(ctx)
                val useDeweyIDs = requestedSwitch(ctx, "useDeweyIDs") ?: false
                val commitTimestampAsString = ctx.queryParam("commitTimestamp").getOrNull(0)
                val resConfigOf: (String) -> ResourceConfiguration = { name ->
                    ResourceConfiguration.Builder(name)
                        .hashType(hashKind)
                        .descendantCounts(descendantCounts)
                        .useDeweyIDs(useDeweyIDs)
                        .customCommitTimestamps(commitTimestampAsString != null).build()
                }
                createAndWriteResource(
                    database, resConfigOf, resPathName, ctx.get<VertxUser>("user")!!,
                    ctx.pathParam("database")!!, CreatePreconditions.of(ctx),
                    { isCreation -> created = isCreation }
                ) { target ->
                    val tempFilePath = Files.createTempFile(UUID.randomUUID().toString(), null)
                    try {
                        withContext(requestContext) {
                            val file = ctx.vertx().fileSystem().open(tempFilePath.toString(), OpenOptions()).coAwait()
                            ctx.request().pipeTo(file).coAwait()
                            withContext(Dispatchers.IO) {
                                database.beginResourceSession(target).use { manager ->
                                    val imported = insertResourceSubtreeAsFirstChild(manager, tempFilePath, ctx)
                                    if (imported.maxNodeKey <= MAX_NODES_TO_SERIALIZE) {
                                        body = serializeResource(manager, imported.revision, ctx)
                                    }
                                    putPublishedToken(ctx, manager.resourceConfig, imported.revision)
                                }
                            }
                        }
                    } finally {
                        Files.deleteIfExists(tempFilePath)
                    }
                }
            }
            ctx.response().setStatusCode(if (created) 201 else 200)
            if (body != null) {
                ctx.response().end(body)
            } else {
                ctx.response().end()
            }
        }
    }

    override fun openDatabase(dbFile: Path, user: User): Database<XmlResourceSession> =
        Databases.openXmlDatabase(dbFile, user)

    /**
     * Imports one staged upload of `POST /{database}`. The event reader streams the file, so an
     * upload is never held in memory as a whole.
     */
    override fun insertUploadedResource(manager: XmlResourceSession, file: Path, dropWhitespaceOnlyText: Boolean) {
        manager.beginNodeTrx().use { wtx ->
            FileInputStream(file.toFile()).use { input ->
                val eventStream = readingBody { eventStream(input, dropWhitespaceOnlyText) }
                try {
                    readingBody {
                        wtx.insertSubtreeAsFirstChild(eventStream, XmlNodeTrx.Commit.No)
                        requireDocumentEnd(eventStream)
                    }
                } finally {
                    eventStream.close()
                }
            }
            wtx.commit()
        }
    }

    /** The events of the document in [input], without its texts of white space only if asked for (REST-227). */
    private fun eventStream(input: FileInputStream, dropWhitespaceOnlyText: Boolean): XMLEventReader {
        val eventStream = XmlShredder.createFileReader(input)
        return if (dropWhitespaceOnlyText) XmlShredder.dropWhitespaceOnlyText(eventStream) else eventStream
    }

    override fun serializeResource(
        manager: XmlResourceSession,
        revision: Int,
        routingContext: RoutingContext
    ): Buffer {
        val out = ByteArrayOutputStream()
        val serializerBuilder = XmlSerializer.XmlSerializerBuilder(manager, out, revision)
        val serializer = serializerBuilder.buildAnswer(routingContext)

        return XmlSerializeHelper().serializeXml(
            serializer, out, routingContext, manager, intArrayOf(revision)
        )
    }


    internal fun insertResourceSubtreeAsFirstChild(
        manager: XmlResourceSession,
        filePath: Path,
        ctx: RoutingContext
    ): ImportedResource {
        val commitMessage = ctx.queryParam("commitMessage").getOrNull(0)
        val commitTimestamp = requestedCommitTimestamp(ctx)

        val wtx = manager.beginNodeTrx()
        return wtx.use {
            val inputStream = FileInputStream(filePath.toFile())
            return@use inputStream.use {
                val eventStream = readingBody { eventStream(inputStream, dropsWhitespaceOnlyText(ctx)) }
                readingBody {
                    wtx.insertSubtreeAsFirstChild(eventStream, XmlNodeTrx.Commit.No)
                    requireDocumentEnd(eventStream)
                }
                eventStream.close()
                wtx.commit(commitMessage, commitTimestamp)
                ImportedResource(wtx.revisionNumber - 1, wtx.maxNodeKey)
            }
        }
    }

    override fun createDatabase(dbConfig: DatabaseConfiguration?) {
        Databases.createXmlDatabase(dbConfig)
    }
}
