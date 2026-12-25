package io.sirix.rest.crud

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap

/**
 * The turns of the updates and deletes of one resource (REST-225).
 *
 * They run one after the other, in the order of their requests, so however many arrive for one
 * resource, each waits only for a writer that is no request of this kind, and a delete does not find
 * the session of an update still open. A request that waits for its turn is suspended and occupies no
 * thread; requests of different resources do not wait for each other.
 */
internal object WriteTurns {

    /** The turn of one resource, and how many requests have it or wait for it. */
    private class Turn(val mutex: Mutex, val requests: Int)

    /** Holds a resource only while a request has or awaits its turn. */
    private val turns = ConcurrentHashMap<Path, Turn>()

    /** The resources with a request that has or awaits its turn. */
    internal val resources: Int get() = turns.size

    /** Runs [block], which may block its thread, once every earlier request for [resource] has finished. */
    suspend fun <T> inTurn(resource: Path, block: () -> T): T {
        val turn = checkNotNull(turns.compute(resource) { _, turn ->
            if (turn == null) Turn(Mutex(), 1) else Turn(turn.mutex, turn.requests + 1)
        })
        try {
            return turn.mutex.withLock { withContext(RequestDispatchers.writes) { block() } }
        } finally {
            turns.compute(resource) { _, current ->
                checkNotNull(current)
                if (current.requests == 1) null else Turn(current.mutex, current.requests - 1)
            }
        }
    }
}
