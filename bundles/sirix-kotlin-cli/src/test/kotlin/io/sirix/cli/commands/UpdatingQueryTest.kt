package io.sirix.cli.commands

import io.brackit.query.QueryContext
import io.brackit.query.QueryException
import io.brackit.query.atomic.Int32
import io.brackit.query.atomic.QNm
import io.brackit.query.function.AbstractFunction
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Signature
import io.brackit.query.jdm.type.AtomicType
import io.brackit.query.jdm.type.Cardinality
import io.brackit.query.jdm.type.SequenceType
import io.brackit.query.module.Functions
import io.brackit.query.module.Namespaces
import io.brackit.query.module.StaticContext
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.json.JsonResourceSession
import io.sirix.cli.MetaDataEnum
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.spec.Verifies
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.ByteArrayOutputStream
import java.io.StringWriter
import java.time.LocalDateTime
import java.time.ZoneId
import java.util.concurrent.atomic.AtomicInteger

/** The `query` command evaluates an updating query once, and starts from the revision it names. */
@Verifies("QRY-814")
@Verifies("QRY-813")
internal class UpdatingQueryTest : CliCommandTest() {

    /** `cu:tick()` answers how often it has been called. [meanwhile] is what another writer does then. */
    private object Tick : AbstractFunction(
        QNm("urn:cli-update", "cu", "tick"), Signature(SequenceType(AtomicType.INR, Cardinality.One)), true
    ) {
        val calls = AtomicInteger()
        var meanwhile: () -> Unit = {}

        private fun readResolve(): Any = Tick

        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence =
            Int32(calls.incrementAndGet()).also { meanwhile() }
    }

    @BeforeEach
    fun setUp() {
        Namespaces.predefine("cu", "urn:cli-update")
        Functions.predefine(Tick)
        Tick.calls.set(0)
        Tick.meanwhile = {}
        sirixTestFile = createSirixTestFileName()
    }

    @AfterEach
    fun tearDown() {
        Tick.meanwhile = {}
        removeTestDatabase(LOGGER)
    }

    @Test
    fun aJsonUpdateIsEvaluatedOnce() {
        createJsonDatabase()
        setupTestDbJsonFromString(sirixTestFile, "[1]")
        val before = json().first
        for (page in listOf(null, 0L)) {
            Tick.calls.set(0)
            query("let \$t := cu:tick() return insert json \$t into $$", page = page)
            assertEquals(1, Tick.calls.get())
        }
        assertEquals(before + 2 to "[1,1,1]", json())
    }

    @Test
    fun anXmlUpdateIsEvaluatedOnce() {
        createXmlDatabase()
        setupTestDbXmlFromString(sirixTestFile, "<r/>")
        val before = xml().first
        query("let \$t := cu:tick() return insert node <n>{\$t}</n> into /r")
        assertEquals(1, Tick.calls.get())
        val (revision, document) = xml()
        assertEquals(before + 1 to "<r><n>1</n></r>", revision to document.replace(" xmlns=\"\"", ""))
    }

    @Test
    fun aNamedRevisionIsTheStart() {
        createJsonDatabase()
        setupTestDbJsonFromString(sirixTestFile, "[1]")
        val first = json().first
        query("insert json 2 into $$")
        query("insert json 3 into $$", revision = first)
        assertEquals(first + 2 to "[1,3]", json())
        query("insert json 4 into $$")
        assertEquals(first + 3 to "[1,3,4]", json())
        query("insert json 5 into $$", at = Databases.openJsonDatabase(path()).use { timestampOf(it, first + 1) })
        assertEquals(first + 4 to "[1,2,5]", json())
    }

    @Test
    fun aNamedRevisionIsTheStartInXml() {
        createXmlDatabase()
        setupTestDbXmlFromString(sirixTestFile, "<r/>")
        val first = xml().first
        query("insert node <n2/> into /r")
        query("insert node <n3/> into /r", revision = first)
        val (revision, document) = xml()
        assertEquals(first + 2 to "<r><n3/></r>", revision to document.replace(" xmlns=\"\"", ""))
    }

    /** A command that names no revision is refused when another writer was faster, and says so. */
    @Test
    fun anOvertakenChangeIsRefused() {
        createJsonDatabase()
        setupTestDbJsonFromString(sirixTestFile, "[1]")
        val before = json().first
        Tick.meanwhile = {
            Databases.openJsonDatabase(path()).use { database ->
                database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
                    session.beginNodeTrx().use { writer ->
                        writer.moveToDocumentRoot()
                        writer.moveToFirstChild()
                        writer.insertNumberValueAsLastChild(7)
                        writer.commit()
                    }
                }
            }
        }
        val refusal = assertThrows(QueryException::class.java) { query("let \$t := cu:tick() return insert json \$t into $$") }
        assertEquals("SIRIXDBF0008", refusal.code.localName)
        assertEquals(before + 1 to "[1,7]", json())
    }

    @Test
    fun anOvertakenXmlChangeIsRefused() {
        createXmlDatabase()
        setupTestDbXmlFromString(sirixTestFile, "<r/>")
        val before = xml().first
        Tick.meanwhile = {
            Databases.openXmlDatabase(path()).use { database ->
                database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
                    session.beginNodeTrx().use { writer ->
                        writer.moveToDocumentRoot()
                        writer.moveToFirstChild()
                        writer.insertCommentAsFirstChild("other")
                        writer.commit()
                    }
                }
            }
        }
        val refusal = assertThrows(QueryException::class.java) {
            query("let \$t := cu:tick() return insert node <n>{\$t}</n> into /r")
        }
        assertEquals("SIRIXDBF0008", refusal.code.localName)
        assertEquals(before + 1 to "<r><!--other--></r>", xml())
    }

    private fun timestampOf(database: Database<JsonResourceSession>, revision: Int): LocalDateTime =
        database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
            session.beginNodeReadOnlyTrx(revision).use { LocalDateTime.ofInstant(it.revisionTimestamp, ZoneId.systemDefault()) }
        }

    private fun query(text: String, revision: Int? = null, page: Long? = null, at: LocalDateTime? = null) =
        Query(
            giveACliOptions(), QueryOptions(
                queryStr = text, resource = CliCommandTestConstants.TEST_RESOURCE, revision = revision,
                revisionTimestamp = at, startRevision = null, endRevision = null, startRevisionTimestamp = null,
                endRevisionTimestamp = null, nodeId = null, nextTopLevelNodes = null, lastTopLevelNodeKey = null,
                startResultSeqIndex = page, endResultSeqIndex = null, maxLevel = null, metaData = MetaDataEnum.NONE,
                prettyPrint = false, user = null
            )
        ).execute()

    private fun json(): Pair<Int, String> =
        Databases.openJsonDatabase(path()).use { database ->
            database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
                val out = StringWriter()
                JsonSerializer.newBuilder(session, out).build().call()
                session.mostRecentRevisionNumber to out.toString()
            }
        }

    private fun xml(): Pair<Int, String> =
        Databases.openXmlDatabase(path()).use { database ->
            database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
                val out = ByteArrayOutputStream()
                XmlSerializer.newBuilder(session, out).build().call()
                session.mostRecentRevisionNumber to out.toString()
            }
        }

    private companion object {
        val LOGGER: Logger = LoggerFactory.getLogger(UpdatingQueryTest::class.java)
    }
}
