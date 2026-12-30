package io.sirix.rest.crud

import io.brackit.query.Query
import io.brackit.query.QueryException
import io.brackit.query.node.parser.DocumentParser
import io.sirix.access.Databases
import io.sirix.access.MutationGate
import io.sirix.api.Database
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.rest.crud.xml.XmlSessionDBStore
import io.vertx.core.Future
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import org.mockito.Mockito
import java.io.PrintWriter
import java.io.StringWriter
import java.nio.file.Path
import java.time.Duration

/** The database every caller of a case stores into; it is missing when the callers start. */
internal const val DATABASE = "db"

/** The document model a query function writes: `jn:` functions write JSON, `xn:` functions XML. */
enum class Model(private val prefix: String) {
    JSON("jn"), XML("xn");

    /** A `store` or `load` call adding [value] as [resource]. */
    fun call(function: String, resource: String, value: String): String {
        val content = when {
            this == JSON -> "'{\"v\":\"$value\"}'"
            function == "store" -> "<v>$value</v>"
            else -> "'<v>$value</v>'"
        }
        return "$prefix:$function('$DATABASE','$resource',$content)"
    }

    fun document(value: String): String = if (this == JSON) "{\"v\":\"$value\"}" else "<v>$value</v>"
}

/**
 * Runs store and load queries as concurrent REST requests do: every caller has its own session store
 * over its own library store, on one location.
 */
internal class ConcurrentStoreFixture(private val location: Path, private val model: Model) {

    /** One request: its query runs on its own thread; [failure] is what it answered, if it failed. */
    inner class Caller(private val query: String, vararg roles: String) {
        private val user = User.fromName("caller").also { user ->
            user.authorizations().put("test-provider", roles.map { RoleBasedAuthorization.create(it) }.toSet())
        }

        @Volatile
        private var outcome: Result<Unit>? = null

        private val thread = Thread { outcome = runCatching { withGuardedStore(user) { chain, context -> evaluate(chain, context) } } }

        val failure: Throwable? get() = checkNotNull(outcome) { "The caller has not finished" }.exceptionOrNull()

        /** The code of the query error the caller was answered with, or `null` when it succeeded. */
        val refusal: String?
            get() = failure?.let { thrown ->
                generateSequence(thrown) { it.cause }.filterIsInstance<QueryException>().firstOrNull()?.code?.localName
                    ?: thrown.toString()
            }

        private fun evaluate(chain: SirixCompileChain, context: SirixQueryContext) {
            Query(chain, query).evaluate(context)
        }

        /** Starts the request and returns once it waits for the database hold, having found no database. */
        fun startAndPark() {
            thread.start()
            val deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos()
            while (!waitsForDatabase()) {
                check(thread.isAlive) { "The caller finished without waiting for the database: $outcome" }
                check(System.nanoTime() < deadline) { "The caller never waited for the database" }
                Thread.sleep(1)
            }
        }

        private fun waitsForDatabase(): Boolean = thread.state == Thread.State.WAITING &&
            thread.stackTrace.any { it.className == MutationGate::class.java.name && it.methodName == "acquireDatabase" }

        /** Waits for a started request to end, bounded; a request never started has nothing to end. */
        fun join() {
            if (thread.state == Thread.State.NEW) {
                return
            }
            // The answer of join, not isAlive afterwards: a thread that has ended can look alive for a moment.
            check(thread.join(Duration.ofMinutes(1))) { "The caller did not finish" }
        }
    }

    /**
     * Holds the database while [callers] start and [meanwhile] runs, then lets all of them finish.
     *
     * Every caller has ended once this returns or throws, a failed park and a throwing [meanwhile]
     * included: one left running would go on shredding into [location] and mutating the global
     * database registry while the case tears them down. A failure while joining is reported under
     * the failure the case was meant to catch, as a suppressed one.
     */
    fun race(callers: List<Caller>, meanwhile: () -> Unit = {}) {
        val raced = runCatching {
            MutationGate.acquireDatabase(location.resolve(DATABASE)).use {
                callers.forEach { it.startAndPark() }
                meanwhile()
            }
        }.exceptionOrNull()
        val joined = joinAll(callers)
        if (raced != null) {
            joined?.let(raced::addSuppressed)
            throw raced
        }
        if (joined != null) {
            throw joined
        }
    }

    /** Joins every caller, bounded, and answers the first failure with the rest suppressed. */
    private fun joinAll(callers: List<Caller>): Throwable? {
        var failure: Throwable? = null
        for (caller in callers) {
            val thrown = runCatching { caller.join() }.exceptionOrNull() ?: continue
            val first = failure
            if (first == null) failure = thrown else first.addSuppressed(thrown)
        }
        return failure
    }

    /** Creates the database with one resource, as another request that got there first. */
    fun createDatabase(resource: String, value: String) {
        val document = model.document(value)
        when (model) {
            Model.JSON -> BasicJsonDBStore.newBuilder().location(location).build().use { it.create(DATABASE, resource, document) }
            Model.XML -> BasicXmlDBStore.newBuilder().location(location).build().use { it.create(DATABASE, resource, DocumentParser(document)) }
        }
    }

    /** Every resource of the database with its content and number of revisions, read from disk. */
    fun resources(): Map<String, Pair<String, Int>> {
        Databases.clearGlobalCaches()
        return when (model) {
            Model.JSON -> Databases.openJsonDatabase(location.resolve(DATABASE)).use { resources(it, "jn") }
            Model.XML -> Databases.openXmlDatabase(location.resolve(DATABASE)).use { resources(it, "xn") }
        }
    }

    private fun resources(database: Database<*>, prefix: String): Map<String, Pair<String, Int>> =
        database.listResources().map { it.fileName.toString() }.associateWith { name ->
            val revisions = database.beginResourceSession(name).use { it.mostRecentRevisionNumber }
            read("$prefix:doc('$DATABASE','$name')") to revisions
        }

    private fun read(query: String): String {
        val out = StringWriter()
        withStore { chain, context -> PrintWriter(out).use { Query(chain, query).serialize(context, it) } }
        return out.toString()
    }

    private fun withStore(body: (SirixCompileChain, SirixQueryContext) -> Unit) = when (model) {
        Model.JSON -> BasicJsonDBStore.newBuilder().location(location).build().use { store ->
            SirixQueryContext.createWithJsonStore(store).use { context ->
                SirixCompileChain.createWithJsonStore(store).use { body(it, context) }
            }
        }
        Model.XML -> BasicXmlDBStore.newBuilder().location(location).build().use { store ->
            SirixQueryContext.createWithNodeStore(store).use { context ->
                SirixCompileChain.createWithNodeStore(store).use { body(it, context) }
            }
        }
    }

    private fun withGuardedStore(user: User, body: (SirixCompileChain, SirixQueryContext) -> Unit) = when (model) {
        Model.JSON -> BasicJsonDBStore.newBuilder().location(location).build().use { store ->
            val guarded = JsonSessionDBStore(routingContext, store, user, authorizations, resultWindow = false)
            SirixQueryContext.createWithJsonStore(guarded).use { context ->
                SirixCompileChain.createWithJsonStore(guarded).use { body(it, context) }
            }
        }
        Model.XML -> BasicXmlDBStore.newBuilder().location(location).build().use { store ->
            val guarded = XmlSessionDBStore(routingContext, store, user, authorizations, resultWindow = false)
            SirixQueryContext.createWithNodeStore(guarded).use { context ->
                SirixCompileChain.createWithNodeStore(guarded).use { body(it, context) }
            }
        }
    }

    private companion object {
        private val routingContext: RoutingContext = Mockito.mock(RoutingContext::class.java)

        private val authorizations: AuthorizationProvider = Mockito.mock(AuthorizationProvider::class.java).also {
            Mockito.`when`(it.getAuthorizations(Mockito.any())).thenReturn(Future.succeededFuture())
        }
    }
}
