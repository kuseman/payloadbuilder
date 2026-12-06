package se.kuseman.payloadbuilder.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.StringWriter;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.core.catalog.CatalogRegistry;
import se.kuseman.payloadbuilder.core.execution.QuerySession;

/** Queries with openjson through the whole engine: one row per JSON object, also for empty objects that have no columns. */
class OpenJsonQueryTest
{
    @Test
    void test_empty_object_gives_a_row_without_columns()
    {
        assertEquals("{}", run("select * from openjson('{}')"));
        assertEquals("{}", run("select * from sys#openjson('{}')"));
        assertEquals("{} {}", run("select * from openjson('[{}, {}]')"));
        assertEquals("{}", run("select x.* from openjson('{}') x"));
        assertEquals("{\"a\":null} {\"a\":null}", run("select x.a from openjson('[{}, {}]') x"));
        assertEquals("{}", run("select * from openjson('[{}]') x where x.a is null"));
    }

    @Test
    void test_row_count_does_not_depend_on_batch_size()
    {
        // One row per object in both. Columns are calculated per batch: in one batch the empty objects get the batch's column
        assertEquals("{\"a\":null} {\"a\":null} {\"a\":1}", run("select * from openjson('[{}, {}, {\"a\":1}]')"));
        assertEquals("{} {} {\"a\":1}", run("select * from openjson('[{}, {}, {\"a\":1}]') with (batch_size = 2)"));
    }

    @Test
    void test_empty_object_in_apply_and_join()
    {
        assertEquals("{\"Value\":1} {\"Value\":2}", run("select * from range(1, 3) r cross apply openjson('[{}]') x"));
        assertEquals("{\"Value\":1} {\"Value\":2}", run("select * from range(1, 3) r outer apply openjson('{}') x"));
        assertEquals("", run("select * from range(1, 3) r inner join openjson('[{}, {}]') x on x.a = r.Value"));
    }

    @Test
    void test_select_into_temporary_table_from_empty_objects()
    {
        assertEquals("{} {}", run("select x.* into #t from openjson('[{}, {}]') x select * from #t"));
    }

    @Test
    void test_count_asterisk()
    {
        assertEquals("{\"c\":2}", run("select count(*) c from openjson('[{}, {}]') group by 1"));
        assertEquals("{\"c\":3}", run("select count(*) c from openjson('[{}, {}, {\"a\":1}]') x group by 1"));
    }

    @Test
    void test_system_catalog_alias()
    {
        assertEquals("{\"a\":1}", run("select * from sys#openjson('{\"a\":1}')"));
        assertEquals("{\"a\":1}", run("select * from openjson('{\"a\":1}')"));
    }

    private static String run(String query)
    {
        QuerySession session = new QuerySession(new CatalogRegistry());
        QueryResult result = Payloadbuilder.compile(session, query)
                .execute(session);
        StringWriter sw = new StringWriter();
        JsonOutputWriter writer = new JsonOutputWriter(sw);
        while (result.hasMoreResults())
        {
            result.writeResult(writer);
        }
        writer.close();
        return sw.toString()
                .replace("\r", "")
                .replace("\n", " ")
                .strip();
    }
}
