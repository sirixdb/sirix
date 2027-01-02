package io.sirix.rest

import io.sirix.access.trx.node.json.InternalJsonNodeTrx
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.DecodeException
import io.vertx.core.parsetools.JsonParser
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Answers
import org.mockito.Mockito
import java.util.concurrent.atomic.AtomicInteger

/** REST-231: a stream may supply exactly one JSON document, regardless of its root's type. */
@Tag("offline")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
internal class JsonStreamingDocumentContractTest {
    private val vertx = Vertx.vertx()

    @AfterAll
    fun closeVertx(): Unit = runBlocking {
        vertx.close().coAwait()
    }

    @ParameterizedTest
    @ValueSource(strings = ["{} {}", "{} []", "{} 1", "[] {}", "[] []", "[] 1", "1 {}", "1 []", "1 2"])
    @Timeout(10)
    @Verifies("REST-231")
    fun aSecondDocumentIsRefusedBeforeAnotherRootIsStored(body: String): Unit = runBlocking {
        // Each leading document has one node. Bound the writer to that one node so storing
        // trailing content cannot fill a resource or leave a malformed tree to traverse.
        val inserted = AtomicInteger()
        val writer = Mockito.mock(InternalJsonNodeTrx::class.java) { call ->
            if (call.method.name.startsWith("insert")) {
                assertEquals(1, inserted.incrementAndGet(), "the second document reached the writer")
                call.mock
            } else {
                Answers.RETURNS_SELF.answer(call)
            }
        }
        Mockito.`when`(writer.nodeKey).thenReturn(1L)

        withContext(vertx.dispatcher()) {
            val parser = JsonParser.newParser()
            val imported = KotlinJsonStreamingShredder(writer, parser, vertx).call()
            parser.handle(Buffer.buffer(body))
            parser.end()
            val refusal = runCatching { imported.coAwait() }.exceptionOrNull()
            assertInstanceOf(DecodeException::class.java, refusal, "trailing content must be refused as invalid JSON")
            assertEquals(1, inserted.get(), "only the first document may reach the writer")
        }
    }
}
