package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.rest.crud.xml.XmlCreate
import io.sirix.service.xml.shredder.XmlShredder
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.file.AsyncFile
import io.vertx.core.file.FileSystem
import io.vertx.core.file.OpenOptions
import io.vertx.core.http.HttpServerResponse
import io.vertx.core.Future
import io.vertx.core.Promise
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.ThreadContextElement
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.ArgumentMatchers.anyString
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`
import org.mockito.Mockito.mockStatic
import org.mockito.MockedStatic
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

@Tag("offline")
class XmlCreateUploadCleanupTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @CsvSource("false,false,false,none", "true,false,false,none", "true,true,false,none", "true,false,true,none",
        "true,false,false,open", "true,false,false,transfer", "true,false,false,parse", "true,false,false,admission",
        "true,false,false,request", "true,false,false,prepare", "true,false,false,allocation")
    fun bufferedUploadIsReleasedOnSuccessRefusalAndCancellation(
        allowed: Boolean, cancelled: Boolean, precondition: Boolean, failureAt: String
    ) {
        val path = directory.resolve("auth")
        Databases.createXmlDatabase(DatabaseConfiguration(path))
        Databases.openXmlDatabase(path).use { database ->
            database.createResource(ResourceConfiguration.newBuilder("doc").build())
            database.beginResourceSession("doc").use { session ->
                session.beginNodeTrx().use { writer ->
                    val reader = XmlShredder.createStringReader("<original/>")
                    try { writer.insertSubtreeAsFirstChild(reader) } finally { reader.close() }
                }
            }
        }
        val actualVertx = Vertx.vertx()
        val requestDispatcher = actualVertx.dispatcher()
        val job = Job()
        val allocated = AtomicReference<Path>()
        val uploadedCompletely = AtomicBoolean(failureAt == "admission" || failureAt == "prepare")
        val cancellation = when {
            failureAt == "allocation" -> CancelAfterTempCreation(job, allocated)
            failureAt == "request" -> CancelBeforeDispatch(job, uploadedCompletely, requestDispatcher)
            failureAt == "admission" || failureAt == "prepare" ->
                CancelBeforeDispatch(job, uploadedCompletely, RequestDispatchers.writes)
            cancelled -> CancelBeforeDispatch(job, uploadedCompletely)
            else -> EmptyCoroutineContext
        }
        val execution = requestDispatcher + job + cancellation
        val blocker = if (failureAt == "admission") Databases.openXmlDatabase(path) else null
        val held = blocker?.beginResourceSession("doc")
        try {
            val uploaded = AtomicReference<Path>()
            val uploadFailure = IllegalStateException("upload unavailable")
            val fileSystem = mock(FileSystem::class.java)
            `when`(fileSystem.open(anyString(), any(OpenOptions::class.java))).thenAnswer { call ->
                val name = call.getArgument<String>(0)
                uploaded.set(Path.of(name))
                when (failureAt) {
                    "open" -> {
                        val pending = Promise.promise<AsyncFile>()
                        actualVertx.runOnContext { pending.fail(uploadFailure) }
                        pending.future()
                    }
                    "request" -> Future.failedFuture<AsyncFile>(uploadFailure)
                    else -> actualVertx.fileSystem().open(name, call.getArgument<OpenOptions>(1))
                }
            }
            val vertx = mock(Vertx::class.java)
            `when`(vertx.fileSystem()).thenReturn(fileSystem)
            val request = mock(HttpServerRequest::class.java)
            `when`(request.pause()).thenReturn(request)
            `when`(request.getHeader("If-None-Match")).thenReturn(if (precondition) "*" else null)
            // The route reads If-Match through the typed constant, which is a different overload.
        `when`(request.getHeader(HttpHeaders.IF_MATCH)).thenReturn(if (failureAt == "prepare") "*" else null)
            val buffered = AtomicReference(Buffer.buffer(if (failureAt == "parse") "<broken" else "<replacement/>"))
            // A paused transport may deliver all buffered bytes immediately when resumed.
            // Without a registered consumer that delivery is lost; a pipe owns subsequent flow.
            `when`(request.resume()).thenAnswer { buffered.set(null); request }
            `when`(request.pipeTo(any(AsyncFile::class.java))).thenAnswer { call ->
                val file = call.getArgument<AsyncFile>(0)
                file.write(buffered.getAndSet(null) ?: Buffer.buffer()).compose { file.end() }
                    .compose {
                        if (failureAt == "transfer") {
                            val pending = Promise.promise<Void>()
                            actualVertx.runOnContext { pending.fail(uploadFailure) }
                            pending.future()
                        }
                        else { uploadedCompletely.set(true); Future.succeededFuture<Void>() }
                    }
            }
            val user = User.fromName("create-only")
            val roles = if (allowed) setOf("create", "modify", "delete") else setOf("create")
            user.authorizations().put("test", roles.map { RoleBasedAuthorization.create(it) }.toSet())
            user.attributes().put("accessToken", JsonObject()
                .put("sub", UUID.randomUUID().toString()).put("preferred_username", "create-only"))
            val context = mock(RoutingContext::class.java)
            `when`(context.vertx()).thenReturn(vertx)
            `when`(context.request()).thenReturn(request)
            `when`(context.get<User>("user")).thenReturn(user)
            `when`(context.pathParam("database")).thenReturn(if (failureAt == "prepare") "missing" else "auth")
            `when`(context.pathParam("resource")).thenReturn("doc")
            `when`(context.queryParam(anyString())).thenAnswer { call ->
                if (failureAt == "request") uploadedCompletely.set(true)
                // Cancellation before the write must win over a body/metadata parse error.
                if (cancelled && call.getArgument<String>(0) == "commitTimestamp") listOf("invalid-timestamp")
                else emptyList<String>()
            }
            val response = mock(HttpServerResponse::class.java)
            `when`(context.response()).thenReturn(response)
            `when`(response.setStatusCode(anyInt())).thenReturn(response)
            `when`(response.putHeader(anyString(), anyString())).thenReturn(response)
            `when`(response.end(any(Buffer::class.java))).thenReturn(Future.succeededFuture())
            if (cancelled || failureAt in setOf("admission", "request", "prepare", "allocation")) {
                assertThrows(CancellationException::class.java) {
                    runBlocking(execution) {
                        if (failureAt == "prepare") XmlCreate(directory).handle(context)
                        else XmlCreate(directory).insertResource(path, "doc", context)
                    }
                }
            } else if (failureAt == "open" || failureAt == "transfer") {
                val refused = assertThrows(IllegalStateException::class.java) {
                    runBlocking(execution) { XmlCreate(directory).insertResource(path, "doc", context) }
                }
                assertEquals(uploadFailure.message, refused.message)
                assertSame(uploadFailure, generateSequence<Throwable>(refused) { it.cause }.last(),
                    "a resumed upload failure must retain its original cause")
            } else if (failureAt == "parse") {
                assertThrows(RuntimeException::class.java) {
                    runBlocking(execution) { XmlCreate(directory).insertResource(path, "doc", context) }
                }
            } else if (allowed && !precondition) {
                runBlocking(execution) { XmlCreate(directory).insertResource(path, "doc", context) }
            } else {
                val refusal = assertThrows(HttpException::class.java) {
                    runBlocking(execution) { XmlCreate(directory).insertResource(path, "doc", context) }
                }
                assertEquals(if (precondition) 412 else 403, refusal.statusCode)
            }
            if (allowed && !precondition && failureAt !in setOf("admission", "request", "prepare", "allocation")) {
                assertNotNull(uploaded.get())
                assertFalse(Files.exists(uploaded.get()), "an acquired upload must be released")
            } else {
                assertNull(uploaded.get(), "a refused PUT must not acquire an upload")
            }
            assertFalse(Files.exists(directory.resolve("missing")), "a cancelled preparation must not create a database")
            if (failureAt == "allocation") {
                assertNotNull(allocated.get(), "the filesystem acquired an actual temporary upload")
                assertFalse(Files.exists(allocated.get()), "cancellation must release an acquired file even before dispatch returns")
            }
            Databases.openXmlDatabase(path).use { database ->
                database.beginResourceSession("doc").use { session ->
                    assertEquals(1, session.mostRecentRevisionNumber)
                    session.beginNodeReadOnlyTrx().use { reader ->
                        reader.moveToFirstChild()
                        assertEquals(if (allowed && !cancelled && !precondition && failureAt == "none") "replacement" else "original", reader.name.localName)
                    }
                }
            }
        } finally {
            held?.close()
            blocker?.close()
            job.cancel()
            runBlocking { actualVertx.close().coAwait() }
            allocated.get()?.let { Files.deleteIfExists(it) }
        }
    }

    /** Fail at the filesystem ownership handoff, preserving real file creation and deletion. */
    private class CancelAfterTempCreation(private val job: Job, private val allocated: AtomicReference<Path>) :
        ThreadContextElement<MockedStatic<Files>?>, AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<CancelAfterTempCreation>

        override fun updateThreadContext(context: CoroutineContext): MockedStatic<Files>? {
            if (context[ContinuationInterceptor] !== RequestDispatchers.writes) return null
            return mockStatic(Files::class.java) { call ->
                val result = call.callRealMethod()
                if (call.method.name == "createTempFile" && result is Path) {
                    allocated.set(result)
                    job.cancel(CancellationException("cancel after upload allocation"))
                }
                result
            }
        }

        override fun restoreThreadContext(context: CoroutineContext, oldState: MockedStatic<Files>?) {
            oldState?.close()
        }
    }

    /** Cancel at a chosen dispatch, before the suspended operation can begin. */
    private class CancelBeforeDispatch(
        private val job: Job, private val ready: AtomicBoolean,
        private val target: ContinuationInterceptor = Dispatchers.IO
    ) :
        ThreadContextElement<Unit>, AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<CancelBeforeDispatch>

        override fun updateThreadContext(context: CoroutineContext) {
            if (ready.get() && context[ContinuationInterceptor] === target) {
                job.cancel(CancellationException("cancel before suspended operation"))
            }
        }

        override fun restoreThreadContext(context: CoroutineContext, oldState: Unit) = Unit
    }
}
