package io.sirix.rest.crud.xml

import io.brackit.query.atomic.QNm
import io.brackit.query.atomic.Str
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Stream
import io.brackit.query.jsonitem.`object`.ArrayObject
import io.brackit.query.node.parser.DocumentParser
import io.brackit.query.node.parser.NodeSubtreeParser
import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.query.node.XmlStoreOptions
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.Mockito
import java.nio.file.Files
import java.nio.file.Path

/** REST-210 / CONF-111: XML options survive authorization on single and multi-resource paths. */
@Tag("offline")
class XmlSessionStoreOptionsTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @CsvSource("create,true", "create,false", "createMany,true", "createMany,false", "import,true", "import,false", "addAll,true", "addAll,false")
    fun creationOptionsRequireCreateAndReachEveryResource(action: String, allowed: Boolean) {
        val user = User.fromName("options-user")
        user.authorizations().put("test", setOf(RoleBasedAuthorization.create(if (allowed) "db-create" else "db-view")))
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val options = XmlStoreOptions.of(ArrayObject(arrayOf(QNm("hashType")), arrayOf<Sequence>(Str("ROLLING"))), "xn:store")
        val many = action == "createMany" || action == "addAll"
        BasicXmlDBStore.newBuilder().location(directory).build().use { delegate ->
            val collection = if (action == "import" || action == "addAll") delegate.create("db") else null
            val session = XmlSessionDBStore(Mockito.mock(RoutingContext::class.java), delegate, user, authz, resultWindow = false)
            val parsers = listOf<NodeSubtreeParser>(DocumentParser("<first/>"), DocumentParser("<second/>"))
            val write = {
                when (action) {
                    "create" -> session.create("db", "r", parsers[0], options)
                    "createMany" -> session.create("db", object : Stream<NodeSubtreeParser> {
                        private val iterator = parsers.iterator()
                        override fun next(): NodeSubtreeParser? = if (iterator.hasNext()) iterator.next() else null
                        override fun close() {}
                    }, options)
                    "import" -> AuthCheckingXmlDBCollection(collection!!, user, authz, resultWindow = false).importResource("r", parsers[0], options)
                    "addAll" -> AuthCheckingXmlDBCollection(collection!!, user, authz, resultWindow = false).addAll(parsers, options)
                }
            }
            if (allowed) write() else assertEquals(403, assertThrows(HttpException::class.java) { write() }.statusCode)
        }
        if (!allowed && (action == "create" || action == "createMany")) {
            assertTrue(!Files.exists(directory.resolve("db")))
            return
        }
        Databases.openXmlDatabase(directory.resolve("db")).use { database ->
            assertEquals(if (allowed) if (many) 2 else 1 else 0, database.listResources().size)
            for (resource in database.listResources()) {
                database.beginResourceSession(resource.fileName.toString()).use { session ->
                    assertEquals(HashType.ROLLING, session.resourceConfig.hashType)
                    session.beginNodeReadOnlyTrx().use { reader ->
                        assertTrue(reader.moveToFirstChild())
                        assertTrue(reader.name.localName in setOf("first", "second"))
                    }
                }
            }
        }
    }
}
