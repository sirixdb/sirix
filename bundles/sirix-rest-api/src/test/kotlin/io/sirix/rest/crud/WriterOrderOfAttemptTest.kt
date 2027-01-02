package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.api.NodeTrx
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito.mock
import java.nio.file.Path

/** QRY-815 over the server: the last attempt takes its writers in the order every query keeps. */
@Verifies("QRY-815")
@Tag("offline")
class WriterOrderOfAttemptTest {

    @TempDir
    lateinit var directory: Path

    /** The ids run against the names, so an order by name or directory is another one. */
    @Test
    fun theLastAttemptTakesItsWritersByTheIdsOfDatabaseAndResource() {
        val ids = mapOf("a" to 9_000_003L, "b" to 9_000_002L, "c" to 9_000_001L)
        for ((name, id) in ids) Databases.createJsonDatabase(DatabaseConfiguration(directory.resolve(name)).setDatabaseId(id))
        BasicJsonDBStore.newBuilder().location(directory).build().use { json ->
            BasicXmlDBStore.newBuilder().location(directory).build().use { xml ->
                val sessions = ids.keys.flatMap { database ->
                    listOf("s", "r").map { resource ->
                        json.lookup(database).add(resource, JsonShredder.createStringReader("[1]")).trx.close()
                        json.lookup(database).getDatabase().beginResourceSession(resource)
                    }
                }
                val taken = ArrayList<String>()
                val policy = mock(QueryWritePolicy::class.java) { call ->
                    val writer = call.arguments.firstOrNull()
                    if (call.method.name == "writerAdmitted" && writer is NodeTrx) {
                        val settings = writer.resourceSession.resourceConfig
                        taken += "${settings.resource.parent.parent.fileName}/${settings.name}"
                    }
                    if (call.method.returnType == Boolean::class.javaPrimitiveType) false else null
                }
                takeWriters(sessions.map { WrittenResource.of(it, false) }, policy, json, xml, null)
                assertEquals(listOf("c/s", "c/r", "b/s", "b/r", "a/s", "a/r"), taken)
                sessions.forEach { session -> session.nodeTrx.get().close() }
            }
        }
    }
}
