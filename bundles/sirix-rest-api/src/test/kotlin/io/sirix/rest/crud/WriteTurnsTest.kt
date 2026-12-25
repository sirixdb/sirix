package io.sirix.rest.crud

import io.sirix.spec.Verifies
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.assertThrows
import java.nio.file.Path
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

/** REST-225 clause 5: the turns of the updates and deletes of one resource. */
@Tag("offline")
@Timeout(30)
class WriteTurnsTest {
    private val resource = Path.of("database", "resource")
    private val other = Path.of("database", "other")

    @Test
    @Verifies("REST-225")
    fun requestsForOneResourceRunOneAfterTheOtherInTheOrderTheyCame() = runBlocking {
        val first = Holder(resource)
        val holding = launch { first.run() }
        first.started.await()
        val order = Collections.synchronizedList(mutableListOf<Int>())
        val running = AtomicInteger()
        // More than the write threads: a request that waits for its turn must not occupy one.
        val waiting = List(200) { request ->
            async(start = CoroutineStart.UNDISPATCHED) {
                WriteTurns.inTurn(resource) {
                    assertEquals(1, running.incrementAndGet())
                    order.add(request)
                    running.decrementAndGet()
                }
            }
        }
        assertEquals("other", WriteTurns.inTurn(other) { "other" })
        first.end.countDown()
        waiting.awaitAll()
        holding.join()
        assertEquals((0 until 200).toList(), order.toList())
        assertEquals(0, WriteTurns.resources)
    }

    @Test
    @Verifies("REST-225")
    fun aRequestWaitsWhileAnEarlierOneRuns() = runBlocking {
        val first = Holder(resource)
        val running = launch { first.run() }
        first.started.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { WriteTurns.inTurn(resource) { first.end.count } }
        assertEquals("other", WriteTurns.inTurn(other) { "other" })
        assertTrue(second.isActive)
        assertEquals(1, WriteTurns.resources, "only the resource that is in use is remembered")
        first.end.countDown()
        assertEquals(0L, second.await(), "the second request ran after the first had ended")
        running.join()
        assertEquals(0, WriteTurns.resources)
    }

    @Test
    @Verifies("REST-225")
    fun aFailedOrCancelledRequestPassesItsTurnOn() = runBlocking {
        val first = Holder(resource)
        val running = launch { first.run() }
        first.started.await()
        var ran = false
        val cancelled = launch(start = CoroutineStart.UNDISPATCHED) { WriteTurns.inTurn(resource) { ran = true } }
        val last = async(start = CoroutineStart.UNDISPATCHED) { WriteTurns.inTurn(resource) { "last" } }
        cancelled.cancelAndJoin()
        first.end.countDown()
        assertEquals("last", last.await())
        assertEquals(false, ran)
        running.join()

        assertThrows<IllegalStateException> {
            runBlocking { WriteTurns.inTurn(resource) { throw IllegalStateException("refused") } }
        }
        assertEquals("next", WriteTurns.inTurn(resource) { "next" })
        assertEquals(0, WriteTurns.resources)
    }

    /** A request that has its turn until the test lets it end. */
    private class Holder(private val resource: Path) {
        val started = CompletableDeferred<Unit>()
        val end = CountDownLatch(1)

        suspend fun run() = WriteTurns.inTurn(resource) {
            started.complete(Unit)
            end.await()
        }
    }
}
