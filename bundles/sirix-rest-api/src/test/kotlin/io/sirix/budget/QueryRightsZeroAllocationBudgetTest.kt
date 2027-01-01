package io.sirix.budget

import io.sirix.rest.crud.QueryRights
import io.sirix.rest.crud.QueryWritePolicy
import io.sirix.spec.Verifies
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.auth.User
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.nio.file.Path

/**
 * REST-226 exact-zero allocation budget (CONV-306): what a query that only reads asks about its rights,
 * for a database it opens and a resource it looks up, allocates nothing.
 *
 * It runs in the `queryRightsAllocationBudgetTest` fork. The standard test tasks leave the class out, and
 * so does the mutation analysis, whose instrumented JVM is not the clean one this measurement needs.
 */
@Tag("offline")
@Verifies("REST-226")
class QueryRightsZeroAllocationBudgetTest {

    @TempDir
    lateinit var directory: Path

    @Test
    fun theChecksOfAReadAllocateNothing() {
        val request = Mockito.mock(HttpServerRequest::class.java, Mockito.withSettings().stubOnly())
        val reading = QueryWritePolicy(request, QueryRights(User.fromName("reader"), directory), false, null)
        val database = directory.resolve("db")
        ZeroAllocationBudget.assertAllocatesNothing(
            ZeroAllocationBudget.Lane.NO_TOP_TIER, "query read authorization", OPERATIONS, BATCHES,
            object : ZeroAllocationBudget.Workload {
                override fun run(operations: Int, plantedObjects: Int): Long {
                    for (i in 0 until operations) {
                        if (i < plantedObjects) ZeroAllocationBudget.plant()
                        reading.checkDatabase(database, false)
                        reading.checkResource(database, "r", false)
                    }
                    return operations.toLong()
                }

                override fun verify(operations: Int, result: Long) {
                    assertEquals(operations.toLong(), result)
                }
            }
        )
    }

    private companion object {
        const val BATCHES = 10
        const val OPERATIONS = 10_000
    }
}
