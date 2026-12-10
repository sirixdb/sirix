package io.sirix.rest.crud.json

import com.google.gson.stream.JsonReader
import io.brackit.query.atomic.Str
import io.brackit.query.jdm.Stream
import io.brackit.query.jdm.json.Object
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.sirix.rest.crud.QuerySnapshot
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.sirix.query.function.ImportInput
import io.sirix.query.ContentOnlyStore
import io.sirix.query.ImplicitRevisionResolver
import io.sirix.query.MutationAuthorization
import io.sirix.rest.crud.SessionMutationAuthorizer
import io.sirix.query.MutationAuthorizer
import io.sirix.query.json.JsonDBCollection
import io.sirix.query.json.JsonDBStore
import java.nio.file.Path

/**
 * The request-scoped JSON store a REST query runs against. [resultWindow] marks a request served as
 * a window of the result sequence, which is evaluated once per page and therefore must not mutate:
 * the authorizer this store hands to [MutationAuthorization] refuses every mutation (REST-219). * The caller sets it for a request under a [snapshot] too, which reads the database as of an
 * earlier instant and must not mutate either (REST-404).
 */
class JsonSessionDBStore(
    private val ctx: RoutingContext,
    private val dbStore: JsonDBStore,
    private val user: User,
    private val authz: AuthorizationProvider,
    private val resultWindow: Boolean,
    /** The snapshot this request reads under (REST-403); `null` without one. */
    private val snapshot: QuerySnapshot? = null
) : JsonDBStore by dbStore, MutationAuthorizer by SessionMutationAuthorizer(user, authz, resultWindow),
    ContentOnlyStore {

    /**
     * Wrap a collection so that every mutating operation performed through it re-checks the
     * caller's authorization. Without this the store-level checks are bypassable: a VIEW token can
     * [lookup] a collection (a read) and then call `add`/`remove`/`delete` directly on it. The
     * collection carries [resultWindow] too: it binds its own authorizer for the mutation guards
     * inside the collection, which must answer for the same request as this store's.
     */
    private fun wrap(collection: JsonDBCollection): JsonDBCollection =
        AuthCheckingJsonDBCollection(collection, user, authz, resultWindow)

    /**
     * The wrapped store's QRY-801 resolver, the snapshot's under a pin (REST-403). Kotlin's `by`
     * delegation forwards only abstract members, so a Java default method such as this one answers
     * its default - the most recent revision - unless the forwarding is written out.
     */
    override fun implicitRevisions(): ImplicitRevisionResolver = dbStore.implicitRevisions()

    override fun lookup(name: String): JsonDBCollection? {
        Auth.checkIfAuthorized(user, name, AuthRole.VIEW, authz)

        // The undecorated store answers null for a database that does not exist. Decorating null
        // threw NullPointerException from the decorator's own initialiser, so absence must pass
        // through: a caller asking whether a target exists is entitled to the answer "it does not".
        val collection = dbStore.lookup(name)
        if (collection == null) {
            if (snapshot != null && snapshot.recordsDatabase(name)) {
                throw HttpException(410, "Snapshot is gone: database '$name' no longer exists")
            }
            return null
        }
        requireRecordedResources(name, collection)
        return wrap(collection)
    }

    /**
     * REST-403: a snapshot is gone once a resource it records no longer exists. The revisions a
     * snapshot pins are answered by the store's QRY-801 resolver, which the collections ask; a
     * resource that is not there is the one part of a pin no resolver can answer.
     */
    private fun requireRecordedResources(name: String, collection: JsonDBCollection) {
        if (snapshot == null) {
            return
        }
        val database = collection.getDatabase()
        for (resource in snapshot.resourcesOf(name)) {
            if (!database.existsResource(resource)) {
                throw HttpException(410, "Snapshot is gone: resource '$name/$resource' no longer exists")
            }
        }
    }

    override fun create(name: String): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name)) }
    }

    override fun create(name: String, path: String): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, path)) }
    }

    override fun create(name: String, path: String, options: Object): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, path, options)) }
    }

    override fun create(name: String, path: Path): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        throw ImportInput.invalidContent("JSON")
    }

    override fun create(name: String, path: Path, options: Object): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        throw ImportInput.invalidContent("JSON")
    }

    override fun createFromPaths(name: String, paths: Stream<Path>): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        throw ImportInput.invalidContent("JSON")
    }

    override fun create(name: String, resourceName: String?, path: Path): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        throw ImportInput.invalidContent("JSON")
    }

    override fun create(name: String, resourceName: String?, path: Path, options: Object): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        throw ImportInput.invalidContent("JSON")
    }

    override fun create(name: String, resourceName: String?, json: String?): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, resourceName, json)) }
    }

    override fun create(
        name: String, resourceName: String?, json: String?, options: Object
    ): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, resourceName, json, options)) }
    }

    override fun create(name: String, resourceName: String?, json: JsonReader): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, resourceName, json)) }
    }

    override fun create(
        name: String,
        resourceName: String?,
        json: JsonReader,
        options: Object
    ): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, resourceName, json, options)) }
    }

    override fun create(name: String, jsonReaders: Set<JsonReader>): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, jsonReaders)) }
    }

    override fun create(name: String, jsonReaders: Set<JsonReader>, options: Object): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.create(name, jsonReaders, options)) }
    }

    override fun createFromUris(name: String, uris: List<String>, options: Object): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        throw ImportInput.invalidContent("JSON")
    }

    override fun createFromJsonStrings(name: String, jsons: Stream<Str>): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.createFromJsonStrings(name, jsons)) }
    }

    override fun createFromJsonStrings(name: String, jsons: Stream<Str>, options: Object): JsonDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<JsonDBCollection, RuntimeException> { wrap(dbStore.createFromJsonStrings(name, jsons, options)) }
    }

    override fun drop(name: String) {
        Auth.checkIfAuthorized(user, name, AuthRole.DELETE, authz)

        return dbStore.drop(name)
    }

    override fun drop(name: String, databasePath: Path) {
        Auth.checkIfAuthorized(user, name, AuthRole.DELETE, authz)

        return dbStore.drop(name, databasePath)
    }

    override fun makeDir(path: String) {
        Auth.checkIfAuthorized(user, path, AuthRole.CREATE, authz)

        return dbStore.makeDir(path)
    }
}
