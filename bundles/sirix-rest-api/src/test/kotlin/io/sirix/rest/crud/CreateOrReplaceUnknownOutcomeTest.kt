package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.ResourceReplacement
import io.sirix.api.json.JsonNodeReadOnlyTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.exception.CommitOutcomeUnknownException
import io.sirix.io.StorageType
import io.sirix.io.fault.ForceFaults
import io.sirix.io.fault.ForceFaults.Loss
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.AdditionalAnswers
import org.mockito.Mockito
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicReference

/**
 * TXN-705 clause 5 and REST-209 at the write boundary of a creation and of a replacement, with a
 * storage whose durability barrier fails inside the import.
 *
 * A request that created or staged the resource it wrote to and removed it again has made the
 * outcome of its commit known: it reports an ordinary failure, with the first failure as cause and
 * the report it replaces as a suppressed exception, and the same request can be sent again. When
 * the removal fails, something of the request may still exist and the report stays.
 */
@Tag("offline")
@Isolated
@Verifies("TXN-705")
@Verifies("REST-209")
class CreateOrReplaceUnknownOutcomeTest {
    @TempDir
    lateinit var directory: Path

    private lateinit var faults: ForceFaults

    @BeforeEach
    fun installFaults() {
        faults = ForceFaults.install(directory.toRealPath())
    }

    @AfterEach
    fun removeFaults() {
        faults.close()
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun aRequestThatRemovedWhatItWroteReportsAnOrdinaryFailureAndCanBeRepeated(replace: Boolean) {
        withDatabase { database ->
            val name = if (replace) "doc" else "fresh"

            val known = assertThrows(IllegalStateException::class.java) {
                AbstractCreateHandler.createAndWriteResource(database, ::config, name, user(), "auth") { target ->
                    faults.arm(1, Loss.LOST)
                    writeValue(database, target, 9)
                }
            }

            assertTrue(faults.fired(), "the armed barrier was never reached")
            assertNull(CommitOutcomeUnknownException.findIn(known), "nothing of the request exists: its outcome is known")
            val report = CommitOutcomeUnknownException.findIn(known.suppressed.single())
            assertNotNull(report, "the report the failure replaces is kept for diagnosis")
            assertSame(report!!.cause, known.cause, "the first failure is the cause")
            assertEquals(setOf("doc"), resources(database), "what the request created or staged is removed")
            assertEquals(2, value(database, "doc"))
            assertEquals(2, revisions(database, "doc"))

            // The ordinary failure is true: the same request, sent again, succeeds.
            faults.arm(0, Loss.KEPT)
            AbstractCreateHandler.createAndWriteResource(database, ::config, name, user(), "auth") { target ->
                writeValue(database, target, 9)
            }
            assertEquals(9, value(database, name))
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun theReportStaysWhenTheRemovalFails(replace: Boolean) {
        withDatabase { database ->
            val name = if (replace) "doc" else "fresh"
            val cleanup = IllegalStateException("the removal failed")
            val staged = AtomicReference<ResourceReplacement>()
            val boundary = Mockito.mock(Database::class.java, AdditionalAnswers.delegatesTo<Database<*>>(database))
            if (replace) {
                Mockito.doAnswer {
                    val real = database.beginResourceReplacement("doc").also { staged.set(it) }
                    object : ResourceReplacement by real {
                        override fun close() {
                            throw cleanup
                        }
                    }
                }.`when`(boundary).beginResourceReplacement("doc")
            } else {
                Mockito.doThrow(cleanup).`when`(boundary).removeResource("fresh")
            }
            try {
                val failure = assertThrows(RuntimeException::class.java) {
                    AbstractCreateHandler.createAndWriteResource(boundary, ::config, name, user(), "auth") { target ->
                        faults.arm(1, Loss.LOST)
                        writeValue(database, target, 9)
                    }
                }

                assertTrue(faults.fired(), "the armed barrier was never reached")
                assertNotNull(CommitOutcomeUnknownException.findIn(failure), "something of the request may still exist")
                assertTrue(failure.suppressed.contains(cleanup), "the failed removal is reported with it")
            } finally {
                // Release the hold of the replacement whose close the test made fail.
                staged.get()?.close()
            }
        }
    }

    private fun writeValue(database: Database<*>, name: String, value: Int) {
        database.beginResourceSession(name).use { session ->
            (session as JsonResourceSession).beginNodeTrx().use { writer ->
                JsonShredder.createStringReader("{\"v\":$value}").use { reader ->
                    writer.insertSubtreeAsFirstChild(reader)
                }
            }
        }
    }

    /** Database `auth` holding resource `doc` with two revisions and value 2. */
    private fun withDatabase(body: (Database<JsonResourceSession>) -> Unit) {
        val path = directory.resolve("auth")
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            database.createResource(config("doc"))
            database.beginResourceSession("doc").use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"v\":1}"))
                    writer.moveToDocumentRoot()
                    writer.moveToFirstChild()
                    writer.moveToFirstChild()
                    writer.moveToFirstChild()
                    writer.setNumberValue(2)
                    writer.commit()
                }
            }
            body(database)
        }
    }

    private fun config(name: String): ResourceConfiguration =
        ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build()

    private fun resources(database: Database<JsonResourceSession>): Set<String> =
        database.listResources().map { it.fileName.toString() }.toSet()

    private fun revisions(database: Database<JsonResourceSession>, name: String): Int =
        database.beginResourceSession(name).use { it.mostRecentRevisionNumber }

    private fun value(database: Database<JsonResourceSession>, name: String): Int =
        database.beginResourceSession(name).use { session ->
            session.beginNodeReadOnlyTrx().use { reader ->
                reader.moveToDocumentRoot()
                reader.moveToFirstChild()
                reader.moveToFirstChild()
                reader.moveToFirstChild()
                (reader as JsonNodeReadOnlyTrx).numberValue.toInt()
            }
        }

    private fun user(): User {
        val user = User.fromName("unknown-outcome-test")
        user.authorizations().put(
            "test",
            setOf("create", "modify", "delete").map { RoleBasedAuthorization.create(it) }.toSet()
        )
        return user
    }
}
