package io.sirix.cli.commands

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.cli.CliOptions
import io.sirix.cli.MetaDataEnum
import io.sirix.service.json.serialize.JsonReadFixture
import io.sirix.service.json.serialize.JsonReadModel
import io.sirix.service.json.serialize.JsonReadModel.Metadata
import io.sirix.service.json.serialize.JsonReadModel.Read
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Path

/** REST-224 for the resource read of `sirix-cli query`: the parameters it offers, over small documents. */
@Verifies("REST-224")
internal class JsonReadCommandTest {

    private companion object {
        /** Without a limit, two that cut, and one beyond 32 bits that limits nothing. */
        val LEVELS = listOf(null, 1L, 2L, (1L shl 32) + 1)
    }

    @TempDir
    lateinit var directory: Path

    @Test
    fun everyReadPrintsTheStoredDocument() {
        val wrong = mutableListOf<String>()
        JsonReadModel.DOCUMENTS.forEachIndexed { index, document ->
            val database = directory.resolve("db$index")
            Databases.createJsonDatabase(DatabaseConfiguration(database))
            Databases.openJsonDatabase(database).use { db ->
                db.createResource(ResourceConfiguration.newBuilder("res").build())
                db.beginResourceSession("res").use { session ->
                    session.beginNodeTrx().use { writer ->
                        JsonReadFixture.insert(writer, document)
                        writer.commit()
                    }
                }
            }
            val model = JsonReadModel(document)
            for (read in reads(model)) {
                runCatching { model.check(read, print(database, read)) }.onFailure { wrong += it.message!! }
            }
            Databases.removeDatabase(database)
        }
        assertEquals(emptyList<String>(), wrong)
    }

    /** A key the revision does not hold is refused; it does not print the whole document instead. */
    @Test
    @Verifies("JAPI-320")
    fun anAbsentNodeIsRefused() {
        val database = directory.resolve("absent")
        Databases.createJsonDatabase(DatabaseConfiguration(database))
        Databases.openJsonDatabase(database).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").build())
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { it.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""{"a":[1,2]}""")) }
            }
        }
        for (metadata in listOf(Metadata.NONE, Metadata.FULL)) {
            val refusal = assertThrows(IllegalArgumentException::class.java) {
                print(database, Read.of(metadata, 99, null, null, null, false))
            }
            assertEquals("Node 99 does not exist in revision 1", refusal.message, metadata.name)
        }
    }

    private fun reads(model: JsonReadModel): List<Read> = buildList {
        for (metadata in Metadata.entries) for (pretty in listOf(false, true)) for (level in LEVELS) {
            for (nodeId in 0L..model.size()) add(Read.of(metadata, nodeId, level, null, null, pretty))
            add(Read.of(metadata, 0, level, null, null, pretty).page(1, null))
        }
    }

    private fun print(database: Path, read: Read): String {
        val options = QueryOptions(
            queryStr = null, resource = "res", revision = null, revisionTimestamp = null, startRevision = null,
            endRevision = null, startRevisionTimestamp = null, endRevisionTimestamp = null,
            nodeId = read.nodeId.takeIf { it > 0 }, nextTopLevelNodes = read.nextTopLevelNodes, lastTopLevelNodeKey = null,
            startResultSeqIndex = null, endResultSeqIndex = null, maxLevel = read.maxLevel,
            metaData = when (read.withMetaData!!) {
                Metadata.NONE -> MetaDataEnum.NONE
                Metadata.NODE_KEY -> MetaDataEnum.NODE_KEY
                Metadata.NODE_KEY_AND_CHILD_COUNT -> MetaDataEnum.NODE_KEY_AND_CHILD_COUNT
                Metadata.FULL -> MetaDataEnum.ALL
            },
            prettyPrint = read.prettyPrint, user = null
        )
        val console = System.out
        val printed = ByteArrayOutputStream()
        System.setOut(PrintStream(printed, true, Charsets.UTF_8))
        try {
            Query(CliOptions(database.toString(), false), options).execute()
        } finally {
            System.setOut(console)
        }
        // The command ends its output with a line break that is not part of the answer.
        return printed.toString(Charsets.UTF_8).removeSuffix(System.lineSeparator())
    }
}
