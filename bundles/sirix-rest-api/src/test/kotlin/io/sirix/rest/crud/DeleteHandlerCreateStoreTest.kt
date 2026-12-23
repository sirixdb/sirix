package io.sirix.rest.crud

import io.sirix.rest.crud.json.JsonDelete
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.rest.crud.xml.XmlDelete
import io.sirix.rest.crud.xml.XmlSessionDBStore
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.RoutingContext
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import java.nio.file.Path

/**
 * Kotlin 2.5 made [RoutingContext.get] nullable; the delete handlers now require the
 * authenticated user. Offline tests never went through [JsonDelete.createStore] /
 * [XmlDelete.createStore], so Sonar's JaCoCo report of those `!!` lines was empty.
 */
@Tag("offline")
class DeleteHandlerCreateStoreTest {

    @Test
    fun jsonDeleteCreateStoreReadsTheUserOnTheContext() {
        val store = JsonDelete(Path.of("."), authz()).createStore(contextWithUser())
        assertInstanceOf(JsonSessionDBStore::class.java, store)
    }

    @Test
    fun xmlDeleteCreateStoreReadsTheUserOnTheContext() {
        val store = XmlDelete(Path.of("."), authz()).createStore(contextWithUser())
        assertInstanceOf(XmlSessionDBStore::class.java, store)
    }

    private fun contextWithUser(): RoutingContext {
        val ctx = Mockito.mock(RoutingContext::class.java)
        Mockito.`when`(ctx.get<User>("user")).thenReturn(User.fromName("deleter"))
        return ctx
    }

    private fun authz(): AuthorizationProvider = Mockito.mock(AuthorizationProvider::class.java)
}
