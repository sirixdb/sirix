package io.sirix.rest

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.parsetools.JsonParser
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.yield
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean

/**
 * REST-231: the answer to a body that is refused reaches a client that writes its whole body first, so
 * the server takes the rest of it, also when it had stopped the client because the import was behind.
 */
@Tag("offline")
internal class ShredderBackPressureTest {
    @TempDir
    lateinit var directory: Path

    @Test
    @Timeout(60)
    @Verifies("REST-231")
    fun aRefusedImportLetsAClientItHadStoppedSendTheRest(): Unit = runBlocking {
        val database = directory.resolve("db")
        Databases.createJsonDatabase(DatabaseConfiguration(database))
        val vertx = Vertx.vertx()
        try {
            Databases.openJsonDatabase(database).use { open ->
                open.createResource(ResourceConfiguration.newBuilder("r").build())
                open.beginResourceSession("r").use { session -> session.beginNodeTrx().use { wtx ->
                    withContext(vertx.dispatcher()) {
                        val flowing = AtomicBoolean(true)
                        val request = Mockito.mock(HttpServerRequest::class.java)
                        Mockito.`when`(request.pause()).thenAnswer { flowing.set(false); request }
                        Mockito.`when`(request.resume()).thenAnswer { flowing.set(true); request }
                        val parser = JsonParser.newParser(request)
                        // Blocking work of one context runs in order: the import waits until the queue is full.
                        val full = CountDownLatch(1)
                        vertx.executeBlocking { full.await() }
                        val imported = KotlinJsonStreamingShredder(wtx, parser, vertx, request, channelCapacity = 8).call()
                        parser.handle(Buffer.buffer("[1] [" + "1,".repeat(100)))
                        assertFalse(flowing.get(), "the client is stopped while the import is behind")

                        full.countDown()
                        assertTrue(runCatching { imported.coAwait() }.isFailure, "a second value is refused")
                        yield()
                        repeat(3) {
                            parser.handle(Buffer.buffer("1,".repeat(100)))
                            assertTrue(flowing.get(), "the client can send the rest")
                        }
                    }
                    wtx.rollback()
                } }
            }
        } finally {
            vertx.close().coAwait()
        }
    }
}
