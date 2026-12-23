package io.sirix.rest.crud

import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import java.nio.file.Files

/**
 * REST-210 for any number of requests that all find the database missing: every requested name ends
 * up holding what exactly one of its callers stored, every other caller of that name is refused with
 * `SIRIXDBF0006`, and no request loses what another one added.
 */
@Tag("offline")
class ConcurrentStoreIntoMissingDatabaseProperty {

    data class Request(val function: String, val resource: String, val mayDelete: Boolean)

    @Property(tries = 40)
    fun everyRequestedNameHoldsOneCallersContent(
        @ForAll model: Model, @ForAll("requests") requests: List<Request>
    ) {
        val location = Files.createTempDirectory("concurrent-store")
        try {
            val fixture = ConcurrentStoreFixture(location, model)
            val callers = requests.mapIndexed { index, request ->
                val roles = if (request.mayDelete) arrayOf("view", "create", "delete") else arrayOf("view", "create")
                fixture.Caller(model.call(request.function, request.resource, "value$index"), *roles)
            }
            fixture.race(callers)
            val stored = fixture.resources()
            assertEquals(requests.map { it.resource }.toSet(), stored.keys)
            for ((name, state) in stored) {
                val sameName = requests.indices.filter { requests[it].resource == name }
                val winners = sameName.filter { callers[it].failure == null }
                assertEquals(1, winners.size, "Callers that stored $name")
                assertEquals(model.document("value${winners.single()}") to 1, state)
                assertTrue((sameName - winners.toSet()).all { callers[it].refusal == "SIRIXDBF0006" })
            }
        } finally {
            location.toFile().deleteRecursively()
        }
    }

    @Provide
    fun requests(): Arbitrary<List<Request>> = Combinators.combine(
        Arbitraries.of("store", "load"), Arbitraries.of("a", "b", "c", "d"), Arbitraries.of(true, false)
    ).`as`(::Request).list().ofMinSize(2).ofMaxSize(5)
}
