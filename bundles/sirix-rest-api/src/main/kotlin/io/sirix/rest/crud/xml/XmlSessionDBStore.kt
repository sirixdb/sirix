package io.sirix.rest.crud.xml

import io.sirix.query.ContentOnlyStore
import io.sirix.query.ImplicitRevisionResolver
import io.sirix.query.MutationAuthorization
import io.sirix.rest.crud.SessionMutationAuthorizer
import io.sirix.query.MutationAuthorizer
import io.sirix.query.node.XmlDBCollection
import io.sirix.query.node.XmlDBStore
import io.sirix.query.node.XmlStoreOptions
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.sirix.rest.crud.QuerySnapshot
import io.brackit.query.jdm.Stream
import io.brackit.query.node.parser.NodeSubtreeParser
import java.time.Instant

/**
 * The request-scoped XML store a REST query runs against. [resultWindow] marks a request served as a
 * window of the result sequence, which is evaluated once per page and therefore must not mutate: the
 * authorizer this store hands to [MutationAuthorization] refuses every mutation (REST-219). * The caller sets it for a request under a [snapshot] too, which reads the database as of an
 * earlier instant and must not mutate either (REST-404).
 */
class XmlSessionDBStore(
    private val ctx: RoutingContext,
    private val dbStore: XmlDBStore,
    private val user: User,
    private val authz: AuthorizationProvider,
    private val resultWindow: Boolean,
    /** The snapshot implicit revision selections resolve through (REST-403); `null` without one. */
    private val snapshot: QuerySnapshot? = null
) : XmlDBStore by dbStore, MutationAuthorizer by SessionMutationAuthorizer(user, authz, resultWindow),
    ContentOnlyStore {

    /**
     * Wrap a collection so that every mutating operation performed through it re-checks the
     * caller's authorization. Without this the store-level checks are bypassable: a VIEW token can
     * [lookup] a collection (a read) and then call `add`/`remove`/`delete` directly on it. The
     * collection carries [resultWindow] too: it binds its own authorizer for the mutation guards
     * inside the collection, which must answer for the same request as this store's.
     */
    private fun wrap(collection: XmlDBCollection): XmlDBCollection =
        AuthCheckingXmlDBCollection(collection, user, authz, resultWindow)

    /**
     * QRY-801 / REST-403: under a snapshot every selection that names no revision, on every route the
     * optimizer chooses and in the functions that start from the most recent revision, reads the
     * revision the snapshot pins. Without one, as the wrapped store answers.
     */
    private val pinnedRevisions: ImplicitRevisionResolver? =
        snapshot?.let { pin -> ImplicitRevisionResolver { database, resource, session -> pin.revisionFor(database, resource, session) } }

    override fun implicitRevisions(): ImplicitRevisionResolver = pinnedRevisions ?: dbStore.implicitRevisions()

    override fun lookup(name: String): XmlDBCollection? {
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
        val checked = wrap(collection)
        return if (snapshot == null) checked else SnapshotPinnedXmlDBCollection(checked, snapshot)
    }

    override fun create(name: String): XmlDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(name)) }
    }

    override fun create(name: String, parser: NodeSubtreeParser): XmlDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(name, parser)) }
    }

    override fun create(
        name: String,
        parser: NodeSubtreeParser,
        commitMessage: String?,
        commitTimestamp: Instant?
    ): XmlDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(name, parser, commitMessage, commitTimestamp)) }
    }

    override fun create(name: String, parsers: Stream<NodeSubtreeParser>): XmlDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(name, parsers)) }
    }

    override fun create(dbName: String, resourceName: String, parsers: NodeSubtreeParser): XmlDBCollection {
        Auth.checkIfAuthorized(user, dbName, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(dbName, resourceName, parsers)) }
    }

    override fun create(
        dbName: String, resourceName: String, parser: NodeSubtreeParser, commitMessage: String?,
        commitTimestamp: Instant?
    ): XmlDBCollection {
        Auth.checkIfAuthorized(user, dbName, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(dbName, resourceName, parser, commitMessage, commitTimestamp)) }
    }

    override fun create(
        dbName: String, resourceName: String?, parser: NodeSubtreeParser, options: XmlStoreOptions
    ): XmlDBCollection {
        Auth.checkIfAuthorized(user, dbName, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(dbName, resourceName, parser, options)) }
    }

    override fun create(name: String, parsers: Stream<NodeSubtreeParser>, options: XmlStoreOptions): XmlDBCollection {
        Auth.checkIfAuthorized(user, name, AuthRole.CREATE, authz)

        return MutationAuthorization.where(this).call<XmlDBCollection, RuntimeException> { wrap(dbStore.create(name, parsers, options)) }
    }

    override fun drop(name: String) {
        Auth.checkIfAuthorized(user, name, AuthRole.DELETE, authz)

        return dbStore.drop(name)
    }

    override fun makeDir(path: String) {
        Auth.checkIfAuthorized(user, path, AuthRole.CREATE, authz)

        return dbStore.makeDir(path)
    }
}
