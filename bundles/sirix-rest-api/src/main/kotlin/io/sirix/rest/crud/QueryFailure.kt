package io.sirix.rest.crud

import io.sirix.query.json.JsonDBStore

/**
 * REST-227: runs [evaluate], the whole evaluation and serialization of one request's query, and rolls
 * back the writers [store] still holds when it ends with any error. The server owns the stores of a
 * request, so no writer in them can belong to somebody else.
 *
 * It must be called inside the scope of the compile chain: closing the chain closes the stores, and
 * the close of the JSON store commits what it finds open. XML stores discard at their close.
 */
internal inline fun savingNothingOnFailure(store: JsonDBStore, evaluate: () -> Unit) {
    try {
        evaluate()
    } catch (failure: Throwable) {
        store.rollbackWriters(failure)
        throw failure
    }
}
