package io.sirix.cli.commands

import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import io.sirix.cli.MetaDataEnum
import io.brackit.query.QueryException
import io.sirix.cli.CliOptions
import io.sirix.spec.Verifies
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.OutputStream
import java.io.PrintStream

internal class QueryTest : CliCommandTest() {

    val xmlSimple = """
        Execute Query. Result is:
        <rest:sequence xmlns:rest="https://sirix.io/rest">
          <rest:item>
            <xml rest:id="1">
              <bar rest:id="2">
                <hello rest:id="3">world</hello>
                <helloo rest:id="5">true</helloo>
              </bar>
              <baz rest:id="7">hello</baz>
              <foo rest:id="9">
                <element rest:id="10">bar</element>
                <element rest:id="12" null="true"/>
                <element rest:id="14">2.33</element>
              </foo>
              <tada rest:id="16">
                <element rest:id="17">
                  <foo rest:id="18">bar</foo>
                </element>
                <element rest:id="20">
                  <baz rest:id="21">false</baz>
                </element>
                <element rest:id="23">boo</element>
                <element rest:id="25"/>
                <element rest:id="26"/>
              </tada>
            </xml>
          </rest:item>
        </rest:sequence>
        Query executed (123)
    """.trimIndent();

    val jsonSimple = """
        Execute Query. Result is:
        {
          "foo": [
            "bar",
            null,
            2.33
          ],
          "bar": {
            "hello": "world",
            "helloo": true
          },
          "baz": "hello",
          "tada": [
            {
              "foo": "bar"
            },
            {
              "baz": false
            },
            "boo",
            {},
            []
          ]
        }
        Query executed (123)
    """.trimIndent();



    companion object {
        @JvmField
        val LOGGER: Logger = LoggerFactory.getLogger(QueryTest::class.java)

        @JvmField
        val sirixQueryTestFileJson = createSirixTestFileName()

        @JvmField
        val sirixQueryTestFileXml = createSirixTestFileName()


        @BeforeAll
        @JvmStatic
        internal fun setup() {
            createJsonDatabase(sirixQueryTestFileJson)
            createXmlDatabase(sirixQueryTestFileXml)
            setupTestDbJsonFromFile(sirixQueryTestFileJson)
            setupTestDbXmlFromFile(sirixQueryTestFileXml)
        }

        @AfterAll
        @JvmStatic
        fun teardown() {
            removeTestDatabase(sirixQueryTestFileJson, LOGGER)
            removeTestDatabase(sirixQueryTestFileXml, LOGGER)
        }
    }

    @Test
    fun testJsonSimple() {
        val byteArrayOutputStream = ByteArrayOutputStream()
        System.setOut(PrintStream(byteArrayOutputStream))

        Query(CliOptions(sirixQueryTestFileJson, true), giveASimpleQueryOption()).execute()

        val queryResult = prepareQueryResult(byteArrayOutputStream)

        assertEquals(jsonSimple, queryResult)
    }

    @Test
    fun testXmlSimple() {
        val byteArrayOutputStream = ByteArrayOutputStream()
        System.setOut(PrintStream(byteArrayOutputStream))

        Query(CliOptions(sirixQueryTestFileXml, true), giveASimpleQueryOption()).execute()

        val queryResult = prepareQueryResult(byteArrayOutputStream)

        assertEquals(xmlSimple, queryResult)
    }

    @Test
    fun testJsonXQuery() {
        val byteArrayOutputStream = ByteArrayOutputStream()
        System.setOut(PrintStream(byteArrayOutputStream))

        Query(CliOptions(sirixQueryTestFileJson, true), giveAJSONiqQueryOption()).execute()

        val queryResult = prepareQueryResult(byteArrayOutputStream)

        // Cat-1: post-fusion (iter#32) the foo array's OBJECT_KEY+ARRAY pair collapses into one
        // OBJECT_NAMED_ARRAY (nodeKey=2). The 3rd element 2.33 shifts from nodeKey=6 to 5.
        assertEquals(
            "Execute Query. Result is:\n{\"rest\":[{\"nodeKey\":5}]}\nQuery executed (123)",
            queryResult
        )
    }

    @Test
    fun testXmlXQuery() {
        val byteArrayOutputStream = ByteArrayOutputStream()
        System.setOut(PrintStream(byteArrayOutputStream))

        Query(CliOptions(sirixQueryTestFileXml, true), giveAXQueryOption()).execute()

        val queryResult = prepareQueryResult(byteArrayOutputStream)

        assertEquals(
            "Execute Query. Result is:\n<result nodeKey=\"14\"/>\nQuery executed (123)",
            queryResult
        )
    }

    @Test
    fun testXmlFunctionPrefixPreservesReservedXmlAttributes() {
        val output = ByteArrayOutputStream()
        val original = System.out
        PrintStream(output).use { stream ->
            try {
                System.setOut(stream)
                val query = giveAXQueryOption().copy(
                    queryStr = "xquery version \"1.0\"; let \$attributes := xn:attribute-count(.) return " +
                        "<result attributes='{\$attributes}' language='{string(<leaf xml:lang=\"en\"/>/@xml:lang)}'/>"
                )
                Query(CliOptions(sirixQueryTestFileXml, true), query).execute()
            } finally {
                System.setOut(original)
            }
        }
        assertEquals(
            "Execute Query. Result is:\n<result attributes=\"0\" language=\"en\"/>\nQuery executed (123)",
            prepareQueryResult(output)
        )
    }

    /** TXN-914: the refusal of the query function reaches the command line, and the store stays as it was. */
    @Test
    @Verifies("TXN-914")
    fun aProjectionRecordPathWithoutAnArrayIsRefused() {
        fun stored() = File(sirixQueryTestFileJson).walk().filter { it.isFile && it.name != ".lock" }
            .associate { it.path to it.readBytes().toList() }

        val before = stored()
        val query = giveAJSONiqQueryOption().copy(
            queryStr = "let \$index := jn:create-projection-index(\$\$, '/bar', ('/bar/hello'), ('string')) return sdb:commit(\$\$)"
        )
        val refused = assertThrows(QueryException::class.java) {
            Query(CliOptions(sirixQueryTestFileJson, true), query).execute()
        }
        assertTrue(
            refused.message!!.contains(
                "The record path '/bar' of a JSON projection index must end in an array, because the rows are the " +
                    "elements of an array, for example '/[]' or '/records/[]'."
            ), refused.message
        )
        assertEquals(before, stored())
    }

    private fun giveASimpleQueryOption() =
        QueryOptions(
            queryStr = null,
            resource = CliCommandTestConstants.TEST_RESOURCE,
            revision = null,
            revisionTimestamp = null,
            startRevision = null,
            endRevision = null,
            startRevisionTimestamp = null,
            endRevisionTimestamp = null,
            nodeId = null,
            nextTopLevelNodes = null,
            lastTopLevelNodeKey = null,
            startResultSeqIndex = null,
            endResultSeqIndex = null,
            maxLevel = null,
            metaData = MetaDataEnum.NONE,
            prettyPrint = true,
            user = null
        )

    private fun giveAXQueryOption() =
        QueryOptions(
            queryStr = "xquery version \"1.0\";let \$nodeKey := sdb:nodekey(/xml/foo/element[3]) return <result nodeKey=\"{ \$nodeKey }\"/>",
            resource = CliCommandTestConstants.TEST_RESOURCE,
            revision = null,
            revisionTimestamp = null,
            startRevision = null,
            endRevision = null,
            startRevisionTimestamp = null,
            endRevisionTimestamp = null,
            nodeId = null,
            nextTopLevelNodes = null,
            lastTopLevelNodeKey = null,
            startResultSeqIndex = null,
            endResultSeqIndex = null,
            maxLevel = null,
            metaData = MetaDataEnum.NONE,
            prettyPrint = true,
            user = null
        )

    private fun giveAJSONiqQueryOption() =
        QueryOptions(
            queryStr = "let \$nodeKey := sdb:nodekey($$.foo[2]) return {\"nodeKey\": \$nodeKey}",
            resource = CliCommandTestConstants.TEST_RESOURCE,
            revision = null,
            revisionTimestamp = null,
            startRevision = null,
            endRevision = null,
            startRevisionTimestamp = null,
            endRevisionTimestamp = null,
            nodeId = null,
            nextTopLevelNodes = null,
            lastTopLevelNodeKey = null,
            startResultSeqIndex = null,
            endResultSeqIndex = null,
            maxLevel = null,
            metaData = MetaDataEnum.NONE,
            prettyPrint = true,
            user = null
        )
}

private fun prepareQueryResult(outputStream: OutputStream): String {
    // println emits \r\n on Windows while the expected literals use \n — normalize before comparing.
    return outputStream.toString().replace("\r\n", "\n").trim().replace("\\d+ms".toRegex(), "123")
}
