package io.sirix.budget

import com.sun.management.ThreadMXBean
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceAccessScope
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.api.json.JsonResourceSession
import io.sirix.rest.crud.QueryRights
import io.sirix.rest.crud.QueryWritePolicy
import io.sirix.spec.Verifies
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.lang.management.ManagementFactory
import java.nio.file.Path

/**
 * REST-226 allocation budget (CONV-301): the decision about a query's rights allocates nothing for a
 * query that only reads, and nothing for the second and every later write through one session.
 *
 * Counted bytes of this thread per operation, after a warm-up. The first write through a session is
 * the positive control: it asks for a right and must be seen to allocate.
 */
@Tag("offline")
@Verifies("REST-226")
class QueryRightsAllocationBudgetTest {

    @TempDir
    lateinit var directory: Path

    private val request: HttpServerRequest =
        Mockito.mock(HttpServerRequest::class.java, Mockito.withSettings().stubOnly())

    private val user: User = User.fromName("writer").also {
        it.authorizations().put("test", setOf(RoleBasedAuthorization.create("db-modify")))
    }

    private fun policy(caller: User = user) = QueryWritePolicy(request, QueryRights(caller, directory), false, null)

    private fun onResource(use: (Path, JsonResourceSession) -> Unit) {
        val path = directory.resolve("db")
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()))
            database.beginResourceSession("r").use { use(path, it) }
        }
    }

    @Test
    fun readingAsksForNoRight() = onResource { path, _ ->
        val reader = Mockito.mock(User::class.java)
        ResourceAccessScope.where(policy(reader)).run {
            Databases.openJsonDatabase(path).use { database ->
                database.beginResourceSession("r").use { session ->
                    session.beginNodeReadOnlyTrx().use { it.moveToFirstChild() }
                    session.getRtxIndexController<JsonIndexController>(1)
                    assertTrue(session.nodeTrx.isEmpty)
                }
            }
        }
        Mockito.verifyNoInteractions(reader)
    }

    @Test
    @Tag("zero-allocation")
    fun aReadAndARepeatedWriteAllocateNothing() = onResource { path, session ->
        val reading = policy()
        val writing = policy()
        ZeroAllocationBudget.assertAllocatesNothing(
            ZeroAllocationBudget.Lane.NO_TOP_TIER, "query read authorization", OPERATIONS, BATCHES,
            object : ZeroAllocationBudget.Workload {
                override fun run(operations: Int, plantedObjects: Int): Long {
                    for (i in 0 until operations) {
                        if (i < plantedObjects) ZeroAllocationBudget.plant()
                        reading.checkDatabase(path, false)
                        reading.checkResource(path, "r", false)
                    }
                    return operations.toLong()
                }

                override fun verify(operations: Int, result: Long) {
                    assertEquals(operations.toLong(), result)
                }
            }
        )
        // Another test of the suite mocks ResourceConfiguration, which instruments the class for the whole
        // JVM: reading the settings then costs 96 bytes by itself. The decision may add nothing to that.
        val settings = bytesPerOperation {
            val config = session.resourceConfig
            sink = config.name
            check(!config.requiresPreconditions())
        }
        val later = bytesPerOperation { writing.checkWrite(session) }
        println("settings of a session $settings, later write $later")
        assertEquals(settings, later, "a later write through a session allocates nothing beyond reading its settings")
        val first = bytesPerOperation { policy().checkWrite(session) }
        val idle = bytesPerOperation { sink = policy() }
        println("query rights, bytes per operation: first write $first, policy of one query $idle")
        assertTrue(first > idle, "the first write asks for a right and must be seen to allocate: $first")
        assertTrue(idle <= POLICY_BYTES, "a query that only reads carries its two policy objects and nothing else: $idle")
    }

    @Volatile
    private var sink: Any? = null

    /** The smallest figure of several batches: another allocation of the JVM on this thread can only add. */
    private fun bytesPerOperation(operation: () -> Unit): Double {
        repeat(20_000) { operation() }
        val threads = ManagementFactory.getThreadMXBean() as ThreadMXBean
        var least = Long.MAX_VALUE
        repeat(BATCHES) {
            val before = threads.currentThreadAllocatedBytes
            for (i in 0 until OPERATIONS) operation()
            least = minOf(least, threads.currentThreadAllocatedBytes - before)
        }
        return least.toDouble() / OPERATIONS
    }

    private companion object {
        const val BATCHES = 10
        const val OPERATIONS = 10_000

        /** Two objects of at most eleven references and flags. */
        const val POLICY_BYTES = 96.0
    }
}
