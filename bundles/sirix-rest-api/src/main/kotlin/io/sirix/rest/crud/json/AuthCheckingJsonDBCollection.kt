package io.sirix.rest.crud.json

import com.google.gson.stream.JsonReader
import io.brackit.query.jdm.json.Object
import io.sirix.query.function.ImportInput
import io.sirix.query.json.JsonDBCollection
import io.sirix.query.json.JsonDBItem
import io.sirix.rest.Auth
import io.sirix.query.MutationAuthorization
import io.sirix.rest.crud.SessionMutationAuthorizer
import io.sirix.rest.AuthRole
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import java.io.InputStream
import java.nio.file.Path

/**
 * A [JsonDBCollection] decorator that enforces per-request authorization on every mutating
 * operation, by composition (Kotlin interface delegation) rather than inheritance.
 *
 * The REST query endpoint runs under the VIEW role and injects a [JsonSessionDBStore] into the
 * brackit query context. Looking a collection up is a read (VIEW) and legitimately returns a
 * collection, but the raw collection then exposes `add`/`remove`/`delete`, which a query such as
 * `jn:store(...)` calls directly on the collection object — bypassing the store-level checks. Every
 * read is delegated straight to [wrapped]; the mutating methods re-check the caller's role first,
 * so a VIEW-only token cannot mutate through a looked-up collection.
 *
 * [resultWindow] is the request's result-window marker, which the authorizer bound here answers
 * with: a request served as a window re-evaluates its query per page and must not mutate (REST-219).
 */
class AuthCheckingJsonDBCollection(
    private val wrapped: JsonDBCollection,
    private val user: User,
    private val authz: AuthorizationProvider,
    resultWindow: Boolean = false
) : JsonDBCollection by wrapped {

    private val mutationAuthorizer = SessionMutationAuthorizer(user, authz, resultWindow)

    private val collectionName: String = wrapped.getName()

    override fun delete() {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.DELETE, authz)
        wrapped.delete()
    }

    override fun remove(documentID: Long) {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.DELETE, authz)
        wrapped.remove(documentID)
    }

    override fun importResource(resourceName: String, reader: JsonReader?, options: Object) {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        MutationAuthorization.where(mutationAuthorizer).run { wrapped.importResource(resourceName, reader, options) }
    }

    override fun addAll(readers: List<JsonReader>, options: Object) {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        MutationAuthorization.where(mutationAuthorizer).run { wrapped.addAll(readers, options) }
    }

    override fun addAllFromUris(uris: List<String>, options: Object) {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        throw ImportInput.invalidContent("JSON")
    }

    override fun add(resourceName: String, reader: JsonReader, options: Object): JsonDBItem {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        return MutationAuthorization.where(mutationAuthorizer).call<JsonDBItem, RuntimeException> { wrapped.add(resourceName, reader, options) }
    }

    override fun add(resourceName: String, reader: JsonReader): JsonDBItem {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        return MutationAuthorization.where(mutationAuthorizer).call<JsonDBItem, RuntimeException> { wrapped.add(resourceName, reader) }
    }

    override fun add(json: String): JsonDBItem {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        return MutationAuthorization.where(mutationAuthorizer).call<JsonDBItem, RuntimeException> { wrapped.add(json) }
    }

    override fun add(file: Path): JsonDBItem {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        throw ImportInput.invalidContent("JSON")
    }

    override fun add(inputStream: InputStream): JsonDBItem {
        Auth.checkIfAuthorized(user, collectionName, AuthRole.CREATE, authz)
        return MutationAuthorization.where(mutationAuthorizer).call<JsonDBItem, RuntimeException> { wrapped.add(inputStream) }
    }

    // Interface delegation does not forward Object methods; key equality on the underlying
    // database (as the concrete collection does) so the decorator remains a drop-in replacement.
    override fun equals(other: Any?): Boolean = wrapped == other

    override fun hashCode(): Int = wrapped.hashCode()

    override fun toString(): String = wrapped.toString()
}
