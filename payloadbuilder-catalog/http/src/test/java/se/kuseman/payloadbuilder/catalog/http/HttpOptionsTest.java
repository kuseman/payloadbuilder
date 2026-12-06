package se.kuseman.payloadbuilder.catalog.http;

import static java.util.Collections.emptyMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.catalog.TestUtils;
import se.kuseman.payloadbuilder.test.ExpressionTestUtils;

/** Test of the option declarations of {@link HttpCatalog} */
class HttpOptionsTest
{
    private final HttpCatalog catalog = new HttpCatalog();
    private final IExecutionContext context = TestUtils.mockExecutionContext("http", emptyMap(), 0, null);

    @Test
    void test_no_accept_header_gives_a_hint_instead_of_forwarded_options()
    {
        List<OptionInfo> options = catalog.getTableOptions(context, "http", QualifiedName.of("endpoint"), List.of());
        List<String> names = names(options);
        assertEquals(names(HttpOptions.TABLE_SOURCE), names);

        OptionInfo accept = options.get(0);
        assertEquals(QualifiedName.of("header", "Accept"), accept.getName());
        String description = accept.getDescription();
        assertTrue(description.contains("`application/json` (`openjson`): *jsonPath*, *unpivot*, *unpivotKey*, *batch_size*"), description);
        assertTrue(description.contains("`text/csv` (`opencsv`)"), description);
        assertTrue(description.contains("`text/xml` (`openxml`)"), description);
    }

    @Test
    void test_accept_header_forwards_the_options_of_the_function()
    {
        List<Option> written = List.of(new Option(QualifiedName.of("header", "accept"), ExpressionTestUtils.createStringExpression("application/json; charset=utf-8")));
        List<OptionInfo> options = catalog.getTableOptions(context, "http", QualifiedName.of("endpoint"), written);
        List<String> names = names(options);
        assertTrue(names.containsAll(List.of("jsonPath", "unpivot", "unpivotKey", "batch_size")), names.toString());
        assertFalse(names.contains("xmlPath"), names.toString());
        assertFalse(names.contains("columnSeparator"), names.toString());

        OptionInfo unpivot = options.stream()
                .filter(o -> o.getName()
                        .toDotDelimited()
                        .equals("unpivot"))
                .findAny()
                .orElseThrow();
        assertTrue(unpivot.getDescription()
                .startsWith("*Forwarded to `openjson` when the response is `application/json`.*"), unpivot.getDescription());
        assertTrue(unpivot.getDomain()
                .isClosed());
        // No hint when the accept header is written
        assertEquals(HttpOptions.HEADER_ACCEPT, options.get(0));
    }

    @Test
    void test_query_function()
    {
        List<String> names = names(catalog.getTableFunction("query")
                .getOptions(context, "http", List.of(), List.of(new Option(QualifiedName.of("header", "Accept"), ExpressionTestUtils.createStringExpression("text/csv")))));
        assertTrue(names.contains("body"), names.toString());
        assertFalse(names.contains("bodypattern"), names.toString());
        assertTrue(names.containsAll(List.of("columnSeparator", "columnHeaders")), names.toString());
    }

    @Test
    void test_header_pattern()
    {
        assertTrue(HttpOptions.HEADER.matches(QualifiedName.of("header", "x-tenant")));
        assertTrue(HttpOptions.HEADER.isPattern());
    }

    private static List<String> names(List<OptionInfo> options)
    {
        return options.stream()
                .map(o -> o.getName()
                        .toDotDelimited())
                .toList();
    }
}
