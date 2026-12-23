package io.sirix.rest.crud

import io.sirix.query.json.JsonDBStore
import io.sirix.query.node.XmlDBStore
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.rest.crud.xml.XmlSessionDBStore
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.Answers
import org.mockito.Mockito
import java.lang.reflect.Method

/**
 * A session store answers for the store it wraps: every default method of the store interface has
 * to reach the wrapped store with the caller's own arguments. Kotlin's `by` delegation skips Java
 * default methods, so one that is not written out silently answers its default instead - and an
 * override that answers without asking the wrapped store, such as `databaseDirectory` returning
 * `null`, is the same defect: it is what let a store replace a database another request had just
 * created (REST-210).
 *
 * The oracle is the wrapped store's own invocation record, not the session store's answer, so a
 * default method added later is covered as soon as the interface declares it.
 */
@Tag("offline")
class SessionStoreDelegationTest {

    @Test
    fun theJsonSessionStoreAsksTheStoreItWraps() =
        assertEveryDefaultMethodAsksTheWrappedStore(JsonDBStore::class.java) {
            JsonSessionDBStore(routingContext(), it, caller(), authorizations(), resultWindow = false)
        }

    @Test
    fun theXmlSessionStoreAsksTheStoreItWraps() =
        assertEveryDefaultMethodAsksTheWrappedStore(XmlDBStore::class.java) {
            XmlSessionDBStore(routingContext(), it, caller(), authorizations(), resultWindow = false)
        }

    private fun <T : Any> assertEveryDefaultMethodAsksTheWrappedStore(store: Class<T>, sessionStore: (T) -> Any) {
        val defaults = store.methods.filter { it.isDefault && !it.isSynthetic && !it.isBridge }
        assertTrue(defaults.isNotEmpty(), "${store.simpleName} declares no default method to check")
        for (method in defaults) {
            // A fresh wrapped store per method, so its record holds this call alone. Its answers
            // are mocks, which differ from every answer the interface defaults give.
            val wrapped = Mockito.mock(store, Answers.RETURNS_MOCKS)
            val arguments = method.parameterTypes.map(::argumentFor).toTypedArray()
            val answer = runCatching { method.invoke(sessionStore(wrapped), *arguments) }
            val asked = Mockito.mockingDetails(wrapped).invocations.map { signature(it.method) to it.arguments.toList() }
            assertEquals(listOf(signature(method) to arguments.toList()), asked) {
                "${store.simpleName}.${signature(method)} must be answered by the wrapped store; " +
                    "the session store answered " +
                    "${answer.exceptionOrNull()?.let { it.cause ?: it } ?: answer.getOrNull()}"
            }
        }
    }

    private fun argumentFor(type: Class<*>): Any =
        if (type == String::class.java) DATABASE_NAME else Mockito.mock(type, Answers.RETURNS_MOCKS)

    private fun signature(method: Method): String =
        "${method.name}(${method.parameterTypes.joinToString(",") { it.simpleName }})"

    private companion object {
        private const val DATABASE_NAME = "db"

        private fun routingContext(): RoutingContext = Mockito.mock(RoutingContext::class.java)

        private fun authorizations(): AuthorizationProvider = Mockito.mock(AuthorizationProvider::class.java)

        /** A caller holding every role, so no default method is refused before it can forward. */
        private fun caller(): User = User.fromName("caller").also { user ->
            user.authorizations().put(
                "test-provider",
                setOf("view", "create", "modify", "delete").map { RoleBasedAuthorization.create(it) }.toSet()
            )
        }
    }
}
