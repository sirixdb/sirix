package io.sirix.rest.crud

import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers

/**
 * The threads of requests that may wait for a writer (REST-225).
 *
 * Such a request blocks its thread: up to the bound of TXN-102 for a resource's writer permit, and for
 * a hold on a resource or database until the create, replace or delete that keeps it has finished. It
 * must therefore wait on a thread nobody else needs. Neither an event loop, nor `executeBlocking`,
 * whose default is one queue for all requests, nor [Dispatchers.IO], which reads and the imports are
 * served from, is such a thread: an import that holds what a request waits for could not go on.
 *
 * Both dispatchers are views of [Dispatchers.IO] with a limit of their own. Their threads come on top
 * of its 64, are shared with it while idle, and are not taken from it.
 */
internal object RequestDispatchers {

    /**
     * Creates, replaces, updates, reverts and deletes. The limit is the one they had together with the
     * reads on [Dispatchers.IO]. A request that holds a resource runs on one of these threads already
     * and does the rest of its work there, on the event loop and on [Dispatchers.IO], so requests
     * that wait can use up the limit without stopping it.
     */
    private const val WRITE_REQUESTS = 64

    /**
     * Queries, any of which may turn out to write while it runs. The limit is that of the Vert.x worker
     * pool they ran on.
     */
    private const val QUERY_REQUESTS = 20

    val writes: CoroutineDispatcher = Dispatchers.IO.limitedParallelism(WRITE_REQUESTS, "write-requests")

    val queries: CoroutineDispatcher = Dispatchers.IO.limitedParallelism(QUERY_REQUESTS, "query-requests")
}
