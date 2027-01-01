package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.DatabasesInternals
import io.sirix.access.trx.node.HashType
import io.sirix.exception.SirixIOException
import io.sirix.io.DurableFiles
import io.sirix.rest.crud.json.JsonCreate
import io.sirix.rest.crud.xml.XmlCreate
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.FileUpload
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.multipart.MultipartForm
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.ThreadContextElement
import kotlinx.coroutines.launch
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import java.util.stream.Collectors
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.CoroutineContext

/**
 * `POST /{database}` — bulk resource creation from a multipart upload (REST-101
 * `createMultipleResources`, with REST-202, REST-210 and REST-216).
 *
 * The contract of the operation in the machine-readable schema, which this suite pins: the request
 * creates the database when it is missing and **imports every uploaded file as a resource named
 * after that file**, answering 201 once all of them are created. All parts must be of one type —
 * all JSON (`application/json`/`text/json`) or all XML (`application/xml`/`text/xml`); a mixture,
 * an unsupported part content type and a request without a usable part are 400. An upload name
 * becomes a filesystem path component, so it is validated like a path parameter before any
 * filesystem access (REST-202): a name carrying `..` or a separator is 400 and creates nothing.
 * The declared creation parameters `hashType` (REST-216) and `useDeweyIDs` apply to every resource
 * of the request. Temporary upload files are released on success and on failure (REST-210). An
 * uploaded file that cannot be imported leaves no half-built resource behind, while files imported
 * before it stay: the route is ordered, not atomic across files, because a file that replaced an
 * existing resource already discarded that resource's history and cannot be compensated.
 *
 * Before this suite the route took the database-only creation branch of
 * [AbstractCreateHandler.handle] (`POST /{database}` carries no `resource` path parameter), so it
 * created the database, answered 201 and left every uploaded file in Vert.x's `file-uploads`
 * directory.
 */
@Tag("offline")
@Timeout(300)
@Isolated
class MultipartResourceUploadTest {
    @TempDir
    lateinit var directory: Path

    private companion object {
        const val DB = "uploads"

        /** The default upload directory of Vert.x's [io.vertx.ext.web.handler.BodyHandler]. */
        val UPLOADS: Path = Path.of("file-uploads")

        /** This process's descriptor table, where the platform exposes one. */
        val PROC_FD: Path = Path.of("/proc/self/fd")

        fun content(xml: Boolean, name: String) = if (xml) "<$name/>" else """{"$name":true}"""

        fun existing(xml: Boolean) = if (xml) "<existing/>" else """{"existing":true}"""
    }

    /** One part of a multipart request: the name the client reports, the bytes and the type. */
    private data class Part(val fileName: String, val content: String, val contentType: String)

    private fun part(xml: Boolean, name: String) =
        Part(name, content(xml, name), DescendantCountRestSupport.contentType(xml))

    /**
     * REST-210's import boundary also obeys withContext's cancellation-before-entry contract:
     * https://kotlinlang.org/api/kotlinx.coroutines/kotlinx-coroutines-core/kotlinx.coroutines/with-context.html
     * A shutdown before the IO worker enters must not import either format. Continuing to write
     * after the caller received cancellation is the independently observable wrong behavior.
     */
    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun cancellationBeforeTheImportWorkerEntersWritesNoResource(xml: Boolean) = runBlocking {
        val vertx = Vertx.vertx()
        try {
            val input = directory.resolve("upload")
            Files.writeString(input, content(xml, "doc"))
            val upload = Mockito.mock(FileUpload::class.java)
            Mockito.`when`(upload.fileName()).thenReturn("doc")
            Mockito.`when`(upload.uploadedFileName()).thenReturn(input.toString())
            val user = User.fromName("upload")
            user.authorizations().put("test", setOf(RoleBasedAuthorization.create("create")))
            user.attributes().put("accessToken", JsonObject()
                .put("sub", "00000000-0000-0000-0000-000000000001")
                .put("preferred_username", "upload"))
            val ctx = Mockito.mock(RoutingContext::class.java)
            Mockito.`when`(ctx.request()).thenReturn(Mockito.mock(HttpServerRequest::class.java))
            Mockito.`when`(ctx.pathParam("database")).thenReturn(DB)
            Mockito.`when`(ctx.fileUploads()).thenReturn(listOf(upload))
            Mockito.`when`(ctx.queryParam(Mockito.anyString())).thenReturn(emptyList())
            Mockito.`when`(ctx.vertx()).thenReturn(vertx)
            Mockito.`when`(ctx.get<User>("user")).thenReturn(user)
            val cancellation = CancelAtImportEntry()
            val failure = AtomicReference<Throwable>()
            val location = DescendantCountRestSupport.database(directory, DB).parent
            launch(cancellation) {
                try {
                    if (xml) XmlCreate(location).handleUploads(ctx) else JsonCreate(location).handleUploads(ctx)
                } catch (caught: Throwable) {
                    failure.set(caught)
                }
            }.join()
            assertTrue(cancellation.entered.get(), "positive control: cancellation occurred on entry to the IO context")
            assertTrue(failure.get() is CancellationException, "the caller must observe cancellation: ${failure.get()}")
            assertTrue(Files.exists(DescendantCountRestSupport.database(directory, DB)),
                "positive control: database preparation completed before the import boundary")
            assertEquals(emptySet<String>(), resources(xml), "a cancelled import must write no resource")
        } finally {
            vertx.close().coAwait()
        }
    }

    /** Public coroutine context hook: cancel deterministically before dispatched user code starts. */
    private class CancelAtImportEntry : ThreadContextElement<Unit>, AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<CancelAtImportEntry>

        val entered = AtomicBoolean()

        override fun updateThreadContext(context: CoroutineContext) {
            if (context[ContinuationInterceptor] === Dispatchers.IO) {
                entered.set(true)
                context[Job]!!.cancel(CancellationException("cancelled before import entry"))
            }
        }

        override fun restoreThreadContext(context: CoroutineContext, oldState: Unit) = Unit
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    @DisplayName("REST-101 createMultipleResources: every uploaded file becomes its own resource")
    fun everyUploadedFileBecomesItsOwnResource(xml: Boolean) = runBlocking {
        val before = stagedUploads()
        val response = post("", part(xml, "first"), part(xml, "second"))
        assertEquals(201, response.statusCode(), response.bodyAsString())
        assertEquals(setOf("first", "second"), resources(xml), "every uploaded file must become a resource")
        for (name in listOf("first", "second")) {
            assertEquals(1 to content(xml, name), DescendantCountRestSupport.snapshot(directory, xml, DB, name),
                "$name must hold the uploaded content in its first revision")
            // The schema's defaults of the two declared creation parameters.
            val configuration = DescendantCountRestSupport.configuration(directory, xml, DB, name)
            assertEquals(HashType.NONE, configuration.hashType, "$name: hashType defaults to NONE")
            assertFalse(configuration.areDeweyIDsStored, "$name: useDeweyIDs defaults to false")
        }
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    @DisplayName("REST-210: an upload of an existing name replaces that resource alone")
    fun anUploadOfAnExistingNameReplacesThatResourceAlone(xml: Boolean) = runBlocking {
        val before = stagedUploads()
        var response: HttpResponse<Buffer>? = null
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            // The working single-resource route creates both resources first.
            for (name in listOf("doc", "keep")) {
                val created = DescendantCountRestSupport.create(client, port, directory,
                    DescendantCountRestSupport.Route.PUT_RESOURCE, xml, DB, name, "", existing(xml))
                assertEquals(201, created.statusCode(), created.bodyAsString())
            }
            response = client.post(port, "127.0.0.1", "/$DB").sendMultipartForm(form(part(xml, "doc"))).coAwait()
        }
        Databases.clearGlobalCaches()
        val result = requireNotNull(response)
        assertEquals(201, result.statusCode(), result.bodyAsString())
        assertEquals(setOf("doc", "keep"), resources(xml), "a replacement must not add or drop a resource")
        assertEquals(1 to content(xml, "doc"), DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
            "a replacement restarts the history with the uploaded content")
        assertEquals(1 to existing(xml), DescendantCountRestSupport.snapshot(directory, xml, DB, "keep"),
            "an unrelated resource must be untouched")
        assertUploadsReleased(before)
    }

    /**
     * REST-212 and REST-210: `POST /{database}` names no single resource, so a supplied precondition
     * — an `If-Match`, an `If-None-Match`, or the legacy request `ETag` header — belongs to none of
     * the resources its uploads may replace. Such a request is refused with 400 and the resource an
     * upload names keeps the content and the history it had; the same upload without the header is
     * imported.
     *
     * The token the request states is the one the first creation published and the replacement below
     * ended, so it is stale: what the route answers is its refusal of the header, not a precondition
     * that happened to hold. `If-None-Match: *` states the create-only precondition of REST-217,
     * which no upload could satisfy on a name that is taken, and which this route does not evaluate.
     *
     * An import ends the history of the resource it replaces and draws a fresh incarnation id
     * (FMT-209), so the surviving token names both what was refused: the same incarnation and the
     * same head revision as before the request.
     */
    @ParameterizedTest
    @CsvSource(
        "true, If-Match, -",
        "false, If-Match, -",
        "true, ETag, -",
        "false, ETag, -",
        "true, If-None-Match, *",
        "false, If-None-Match, *"
    )
    @DisplayName("REST-212: a precondition on the bulk upload is refused and replaces nothing")
    fun aPreconditionOnTheBulkUploadIsRefusedAndReplacesNothing(
        xml: Boolean,
        header: String,
        value: String
    ) = runBlocking {
        val uploaded = if (xml) "<uploaded/>" else """{"uploaded":true}"""
        val before = stagedUploads()
        var refused: HttpResponse<Buffer>? = null
        var survivingToken: String? = null
        var replacedToken: String? = null
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val created = DescendantCountRestSupport.create(client, port, directory,
                DescendantCountRestSupport.Route.PUT_RESOURCE, xml, DB, "doc", "", existing(xml))
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val stale = created.getHeader("ETag")
            assertTrue(!stale.isNullOrEmpty(), "the creation must publish the token this request states")
            val replaced = DescendantCountRestSupport.create(client, port, directory,
                DescendantCountRestSupport.Route.PUT_RESOURCE, xml, DB, "doc", "", content(xml, "doc"))
            assertEquals(200, replaced.statusCode(), replaced.bodyAsString())
            replacedToken = replaced.getHeader("ETag")
            refused = client.post(port, "127.0.0.1", "/$DB").putHeader(header, if (value == "-") stale else value)
                .sendMultipartForm(form(Part("doc", uploaded, DescendantCountRestSupport.contentType(xml))))
                .coAwait()
            survivingToken = client.head(port, "127.0.0.1", "/$DB/doc")
                .putHeader("Accept", DescendantCountRestSupport.contentType(xml))
                .send().coAwait().getHeader("ETag")
        }
        Databases.clearGlobalCaches()
        val result = requireNotNull(refused)
        assertEquals(400, result.statusCode(), result.bodyAsString())
        val body = requireNotNull(result.bodyAsJsonObject()) { "the refusal owes the documented body" }
        assertEquals(400, body.getInteger("statusCode"), result.bodyAsString())
        val message = body.getString("message")
        for (named in listOf("If-Match", "If-None-Match", "ETag", "upload")) {
            assertTrue(message.contains(named), "the refusal must name $named: $message")
        }
        assertEquals(setOf("doc"), resources(xml), "a refused upload must not add or drop a resource")
        assertEquals(1 to content(xml, "doc"), DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
            "a refused upload must leave the resource it names exactly as it was")
        assertTrue(!replacedToken.isNullOrEmpty(), "the replacement must publish the token the upload would end")
        assertEquals(replacedToken, survivingToken,
            "a refused upload must not end the history the resource had")

        // The same upload, without the header, is the positive control: the route still imports it.
        var accepted: HttpResponse<Buffer>? = null
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            accepted = client.post(port, "127.0.0.1", "/$DB")
                .sendMultipartForm(form(Part("doc", uploaded, DescendantCountRestSupport.contentType(xml))))
                .coAwait()
        }
        Databases.clearGlobalCaches()
        assertEquals(201, requireNotNull(accepted).statusCode(), accepted!!.bodyAsString())
        assertEquals(1 to uploaded, DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
            "the same upload without the header must replace the resource")
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    @DisplayName("REST-210: a completed upload releases what it owned, and the same name may be uploaded again")
    fun aCompletedUploadReleasesItsHandlesAndTheNameMayBeUploadedAgain(xml: Boolean) = runBlocking {
        val again = if (xml) "<again/>" else """{"again":true}"""
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val created = client.post(port, "127.0.0.1", "/$DB").sendMultipartForm(form(part(xml, "doc"))).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            // The documented public snapshot lists live user handles, not temporary backends.
            val path = DescendantCountRestSupport.database(directory, DB).toRealPath()
            assertTrue(DatabasesInternals.getOpenDatabases()[path].isNullOrEmpty(),
                "a completed bulk creation must release its request-owned database handle")
            // Nothing the first request held may block a second upload of the same name.
            val replaced = client.post(port, "127.0.0.1", "/$DB")
                .sendMultipartForm(form(Part("doc", again, DescendantCountRestSupport.contentType(xml)))).coAwait()
            assertEquals(201, replaced.statusCode(), replaced.bodyAsString())
            assertTrue(DatabasesInternals.getOpenDatabases()[path].isNullOrEmpty(),
                "the second bulk creation must release its request-owned database handle too")
        }
        Databases.clearGlobalCaches()
        assertEquals(setOf("doc"), resources(xml), "re-uploading a name must not add a resource")
        assertEquals(1 to again, DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
            "the second upload must replace the first with a new history")
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun anUploadInTheOtherDatabaseFormatIsRefused(xml: Boolean) = runBlocking {
        val created = post("", part(xml, "doc"))
        assertEquals(201, created.statusCode(), created.bodyAsString())
        val before = DescendantCountRestSupport.snapshot(directory, xml, DB, "doc")
        for (name in listOf("doc", "new")) {
            val rejected = post("", part(!xml, name))
            assertEquals(415, rejected.statusCode(), rejected.bodyAsString())
            assertEquals(415, rejected.bodyAsJsonObject()!!.getInteger("statusCode"))
            assertEquals(setOf("doc"), resources(xml))
            assertEquals(before, DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"))
        }
    }

    @ParameterizedTest
    @CsvSource("true, false", "false, false", "true, true", "false, true")
    @DisplayName("REST-210: a successful or failed import holds no descriptor of its upload")
    fun anImportHoldsNoDescriptorOfItsUpload(xml: Boolean, malformed: Boolean) = runBlocking {
        // The witness is the process's own descriptor table, which only Linux exposes as a
        // directory; elsewhere the case reports itself skipped rather than asserting less.
        assumeTrue(Files.isDirectory(PROC_FD), "the open-descriptor witness needs /proc/self/fd")
        // The table belongs to the whole process, so the request is judged on its own delta: a
        // descriptor another request in this JVM already held is not this one's to release.
        val before = uploadDescriptors()
        val response = if (malformed) {
            post("", Part("broken", if (xml) "<broken" else "{broken", DescendantCountRestSupport.contentType(xml)))
        } else {
            post("", part(xml, "first"), part(xml, "second"))
        }
        if (malformed) {
            assertEquals(400, response.statusCode(), response.bodyAsString())
            assertEquals(emptySet<String>(), resources(xml), "a failed import must leave no resource")
        } else {
            assertEquals(201, response.statusCode(), response.bodyAsString())
        }
        // The import closes its reader before the response, so the bound only absorbs an
        // asynchronous close by the server; a descriptor the import leaked never clears.
        awaitEmpty({ uploadDescriptors() - before }, 5, "an import must release the upload file it read")
    }

    @Test
    @DisplayName("REST-210: failure to construct an XML reader releases the upload descriptor")
    fun aReaderConstructionFailureReleasesItsUploadDescriptor() = runBlocking {
        assumeTrue(Files.isDirectory(PROC_FD), "the open-descriptor witness needs /proc/self/fd")
        val descriptorsBefore = uploadDescriptors()
        val uploadsBefore = stagedUploads()
        // An unsupported declared encoding fails before a reader exists to close the input.
        val document = "<?xml version=\"1.0\" encoding=\"invalid-encoding\"?><broken/>"
        val response = post("", Part("broken", document, "application/xml"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertEquals(emptySet<String>(), resources(true), "reader acquisition failure must leave no resource")
        assertUploadsReleased(uploadsBefore)
        awaitEmpty({ uploadDescriptors() - descriptorsBefore }, 5, "reader acquisition must release its input")
    }

    @Test
    @DisplayName("REST-202: an unsafe database name is refused before any write")
    fun anUnsafeDatabaseNameIsRefusedBeforeAnyWrite() = runBlocking {
        val before = stagedUploads()
        val name = "up..loads"
        val response = request { client, port ->
            client.post(port, "127.0.0.1", "/$name").sendMultipartForm(form(part(false, "doc"))).coAwait()
        }
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertFalse(Files.exists(DescendantCountRestSupport.database(directory, name)),
            "a refused database name must not create database $name")
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    @DisplayName("REST-216: the declared creation parameters apply to every resource of the request")
    fun declaredCreationParametersApplyToEveryResource(xml: Boolean) = runBlocking {
        val response = post("hashType=ROLLING&useDeweyIDs=true", part(xml, "first"), part(xml, "second"))
        assertEquals(201, response.statusCode(), response.bodyAsString())
        for (name in listOf("first", "second")) {
            val configuration = DescendantCountRestSupport.configuration(directory, xml, DB, name)
            assertEquals(HashType.ROLLING, configuration.hashType, "$name: hashType must apply to every resource")
            assertTrue(configuration.areDeweyIDsStored, "$name: useDeweyIDs must apply to every resource")
        }
    }

    @Test
    @DisplayName("REST-101 createMultipleResources: mixed JSON and XML parts are refused")
    fun mixedPartTypesAreRefusedAndNothingIsCreated() = runBlocking {
        val before = stagedUploads()
        val response = post("", part(false, "json"), part(true, "xml"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertNothingCreated()
        assertUploadsReleased(before)
    }

    @Test
    @DisplayName("REST-101 createMultipleResources: an unsupported part content type is refused, not ignored")
    fun anUnsupportedPartContentTypeIsRefused() = runBlocking {
        val before = stagedUploads()
        val response = post("", Part("plain", "hello", "text/plain"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertNothingCreated()
        assertUploadsReleased(before)
    }

    @Test
    @DisplayName("REST-101 createMultipleResources: a request without an uploaded file is refused")
    fun aRequestWithoutAnUploadedFileIsRefused() = runBlocking {
        val response = request { client, port ->
            client.post(port, "127.0.0.1", "/$DB").sendMultipartForm(MultipartForm.create().attribute("a", "b"))
                .coAwait()
        }
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertNothingCreated()
    }

    @ParameterizedTest
    @ValueSource(strings = ["../escape", "sub/doc", "sub\\doc"])
    @DisplayName("REST-202: an upload name that is not a safe path component is refused before any write")
    fun anUnsafeUploadNameIsRefusedBeforeAnyWrite(name: String) = runBlocking {
        val before = stagedUploads()
        val response = post("", Part(name, """{"a":1}""", "application/json"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertNothingCreated()
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    @DisplayName("REST-210: a malformed upload leaves no half-built resource and releases its upload")
    fun aMalformedUploadLeavesNoResourceBehind(xml: Boolean) = runBlocking {
        val before = stagedUploads()
        val malformed = Part("broken", if (xml) "<broken" else "{broken", DescendantCountRestSupport.contentType(xml))
        val response = post("", part(xml, "first"), malformed)
        assertEquals(400, response.statusCode(), response.bodyAsString())
        val remaining = resources(xml)
        assertFalse(remaining.contains("broken"), "the failing file must leave no resource behind")
        // The decoded part order decides whether "first" was imported before the failure; either
        // way no other resource may appear.
        assertEquals(emptySet<String>(), remaining - setOf("first"), "only the imported file may remain")
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @ValueSource(strings = ["42", "true", "false", "null", "\"héllo\"", "[]", "{}", "123456789012345678901234567890", "0.12345678901234567890123456789"])
    @DisplayName("REST-210: every JSON root kind is persisted without changing its value")
    fun everyJsonRootKindIsImported(document: String) = runBlocking {
        val before = stagedUploads()
        val response = post("", Part("doc", " \n$document\t\n", "application/json"))
        assertEquals(201, response.statusCode(), response.bodyAsString())
        assertEquals(1 to document, DescendantCountRestSupport.snapshot(directory, false, DB, "doc"))
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @ValueSource(strings = ["{\"kept\":1} {\"lost\":2}", "[] []", "42 43", "true false", "null {}", "\"kept\" \"lost\"", "{} garbage", "{} /* trailing comment */", ""])
    @DisplayName("REST-210: a JSON upload must contain exactly one complete document")
    fun incompleteOrTrailingJsonIsRefused(document: String) = runBlocking {
        val before = stagedUploads()
        val response = post("", Part("broken", document, "application/json"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertEquals(emptySet<String>(), resources(false), "no prefix may remain as a resource")
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @ValueSource(strings = ["TRUE", "[False]", "{\"a\":NULL}", "\"line\nbreak\"", "[\"line\nbreak\"]", "{\"a\":\"line\nbreak\"}"])
    @DisplayName("REST-210: JSON literals and strings follow strict syntax in every root kind")
    fun nonstandardJsonSyntaxIsRefused(document: String) = runBlocking {
        // JSON's grammar requires lowercase literals and escaped control characters; a parser's
        // compatibility mode may accept these bytes, but they are not valid uploaded documents.
        val before = stagedUploads()
        val response = post("", Part("broken", document, "application/json"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertEquals(emptySet<String>(), resources(false), "invalid syntax must leave no resource")
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @ValueSource(strings = ["<kept/><lost/>", "<kept/>garbage", "<kept/><!--unfinished", ""])
    @DisplayName("REST-210: an XML upload must contain exactly one complete document")
    fun incompleteOrTrailingXmlIsRefused(document: String) = runBlocking {
        val before = stagedUploads()
        val response = post("", Part("broken", document, "application/xml"))
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertEquals(emptySet<String>(), resources(true), "no prefix may remain as a resource")
        assertUploadsReleased(before)
    }

    @Test
    @DisplayName("REST-210: XML whitespace, comments and processing instructions after the root are valid")
    fun validXmlEpilogIsAccepted() = runBlocking {
        val before = stagedUploads()
        val response = post("", Part("doc", "<kept/> \n<!--done--><?done ok?>\n", "application/xml"))
        assertEquals(201, response.statusCode(), response.bodyAsString())
        assertEquals(1 to "<kept/><!--done--><?done ok?>", DescendantCountRestSupport.snapshot(directory, true, DB, "doc"))
        assertUploadsReleased(before)
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    @DisplayName("REST-210: database creation durability failure prevents every upload import")
    fun databaseCreationFailurePreventsImports(xml: Boolean) = runBlocking {
        val before = stagedUploads()
        val path = DescendantCountRestSupport.database(directory, DB).toAbsolutePath().normalize()
        val failed = AtomicBoolean()
        val response = DurableFiles.observeBarriers { synced ->
            if (synced.toAbsolutePath().normalize() == path &&
                Files.isRegularFile(path.resolve("dbsetting.obj")) &&
                Files.size(path.resolve("dbsetting.obj")) > 0 && failed.compareAndSet(false, true)) {
                throw SirixIOException("Injected database settings durability failure")
            }
        }.use {
            post("", part(xml, "first"), part(xml, "second"))
        }
        assertTrue(failed.get(), "the failure must occur after publishing the database settings")
        assertTrue(response.statusCode() >= 400, "failed creation must fail: ${response.statusCode()}")
        // TXN-617: the failed creation is undone, so no readable settings are left to import files into.
        assertNothingCreated()
        assertUploadsReleased(before)
    }

    // -----------------------------------------------------------------------------------------
    // Harness
    // -----------------------------------------------------------------------------------------

    private suspend fun post(query: String, vararg parts: Part): HttpResponse<Buffer> {
        val suffix = if (query.isEmpty()) "" else "?$query"
        return request { client, port ->
            client.post(port, "127.0.0.1", "/$DB$suffix").sendMultipartForm(form(*parts)).coAwait()
        }
    }

    /** Runs one request against the real verticle and reads the result back through fresh handles. */
    private suspend fun request(
        send: suspend (WebClient, Int) -> HttpResponse<Buffer>
    ): HttpResponse<Buffer> {
        var response: HttpResponse<Buffer>? = null
        DescendantCountRestSupport.withHttp(directory) { client, port -> response = send(client, port) }
        Databases.clearGlobalCaches()
        return requireNotNull(response)
    }

    private fun form(vararg parts: Part): MultipartForm {
        val staging = directory.resolve("staging")
        Files.createDirectories(staging)
        val form = MultipartForm.create()
        parts.forEachIndexed { index, part ->
            // The staged file name is deliberately unrelated to the reported one: the resource name
            // must come from the part's own file name, which is also what a client controls.
            val staged = Files.writeString(staging.resolve("part$index"), part.content)
            form.binaryFileUpload("file$index", part.fileName, staged.toString(), part.contentType)
        }
        return form
    }

    private fun resources(xml: Boolean): Set<String> {
        val path = DescendantCountRestSupport.database(directory, DB)
        val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
        return database.use { it.listResources().map { resource -> resource.fileName.toString() }.toSet() }
    }

    private fun assertNothingCreated() {
        assertFalse(Files.exists(DescendantCountRestSupport.database(directory, DB)),
            "a refused multipart request must not create database $DB")
    }

    /**
     * Waits until the request's staged uploads are gone. The release is the response-end handler of
     * the route's body handler, which the server may still be running when the client already holds
     * the response; the bound is a liveness limit, not a latency assertion.
     */
    private fun assertUploadsReleased(before: Set<String>) {
        awaitEmpty({ stagedUploads() - before }, 30, "REST-210: the request must release its staged uploads")
    }

    /**
     * Waits up to [seconds] for [what] to report nothing left, then asserts it. A release the
     * request owes is eventual: what it still held when the client got the response is closed or
     * deleted right after, while something it leaked never clears. The bound is a liveness limit,
     * not a latency assertion.
     */
    private fun <T> awaitEmpty(what: () -> Collection<T>, seconds: Long, message: String) {
        val deadline = System.nanoTime() + seconds * 1_000_000_000L
        var left = what()
        while (left.isNotEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(50)
            left = what()
        }
        assertEquals(emptyList<T>(), left.toList(), message)
    }

    /**
     * The staged-upload files this process still has open, by the path each descriptor points at,
     * where the platform shows its descriptor table.
     */
    private fun uploadDescriptors(): Set<String> {
        val open = HashSet<String>()
        Files.list(PROC_FD).use { stream ->
            stream.forEach { fd ->
                val target = runCatching { Files.readSymbolicLink(fd).toString() }.getOrNull()
                if (target != null && target.contains(UPLOADS.toString())) {
                    open.add(target)
                }
            }
        }
        return open
    }

    private fun stagedUploads(): Set<String> {
        if (!Files.isDirectory(UPLOADS)) {
            return emptySet()
        }
        return Files.list(UPLOADS).use { stream -> stream.map { it.fileName.toString() }.collect(Collectors.toSet()) }
    }
}
