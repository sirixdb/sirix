package io.sirix.rest

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.exception.SirixUsageException
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.StringWriter
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/** TXN-315 for the loader of the REST server: a body that breaks off leaves nothing to commit. */
@Tag("offline")
@Verifies("TXN-315")
class FailedStreamingLoadTest {

    @TempDir
    lateinit var directory: Path

    /** Clause 1, on a worker thread and on the thread of the caller. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = ["true|[1,{\"a\":2},", "true|{\"a\":{\"b\":[3", "true|[1,2}", "true|[1,nothing]",
        "false|[1,{\"a\":2},", "false|{\"a\":{\"b\":[3", "false|[1,2}", "false|[1,nothing]"])
    fun aBodyThatBreaksOffCommitsNothing(worker: Boolean, body: String) {
        inResource { session, wtx ->
            assertThrows(IllegalArgumentException::class.java) { load(wtx, worker, body) }
            val refusal = assertThrows(SirixUsageException::class.java) { wtx.commit() }
            assertTrue(refusal.message!!.contains("rollback-only"), refusal.message)
            wtx.rollback()
            wtx.moveToDocumentRoot()
            wtx.moveToFirstChild()
            load(wtx, worker, "[5]")
            wtx.commit()
            assertEquals(2, session.mostRecentRevisionNumber)
            assertEquals("[[5],0]", text(session))
        }
    }

    /** Clause 2: nothing was inserted, so the change the caller made before stays. */
    @ParameterizedTest
    @CsvSource("true,]", "true,nothing", "false,]", "false,nothing")
    fun aBodyThatInsertsNothingCostsNothing(worker: Boolean, body: String) {
        inResource { session, wtx ->
            wtx.insertStringValueAsFirstChild("mine")
            wtx.moveToParent()
            assertThrows(IllegalArgumentException::class.java) { load(wtx, worker, body) }
            wtx.commit()
            assertEquals("[\"mine\",0]", text(session))
        }
    }

    private fun load(wtx: JsonNodeTrx, worker: Boolean, body: String) {
        val parser = JsonBodyParser()
        if (!worker) {
            KotlinJsonStreamingShredder(wtx, parser).call()
            parser.handle(Buffer.buffer(body))
            parser.end()
            return
        }
        val vertx = Vertx.vertx()
        try {
            val loaded = KotlinJsonStreamingShredder(wtx, parser, vertx).call()
            parser.handle(Buffer.buffer(body))
            parser.end()
            loaded.toCompletionStage().toCompletableFuture().handle { _, failure -> failure }
                .get(30, TimeUnit.SECONDS)?.let { throw it }
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS)
        }
    }

    private fun inResource(test: (JsonResourceSession, JsonNodeTrx) -> Unit) {
        val path = directory.resolve("database")
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            database.createResource(ResourceConfiguration.newBuilder("resource").build())
            database.beginResourceSession("resource").use { session ->
                session.beginNodeTrx().use { wtx ->
                    wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0]"), JsonNodeTrx.Commit.NO)
                    wtx.commit()
                    wtx.moveToDocumentRoot()
                    wtx.moveToFirstChild()
                    test(session, wtx)
                }
            }
        }
    }

    private fun text(session: JsonResourceSession): String {
        val writer = StringWriter()
        JsonSerializer.Builder(session, writer).build().call()
        return writer.toString()
    }
}
