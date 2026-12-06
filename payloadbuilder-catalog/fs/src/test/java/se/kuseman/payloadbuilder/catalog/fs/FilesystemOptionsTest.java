package se.kuseman.payloadbuilder.catalog.fs;

import static java.util.Collections.emptyMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.catalog.TestUtils;
import se.kuseman.payloadbuilder.core.expression.LiteralStringExpression;

/** Test of {@link FilesystemCatalog#getTableOptions} */
class FilesystemOptionsTest
{
    private final FilesystemCatalog catalog = new FilesystemCatalog();
    private final IExecutionContext context = TestUtils.mockExecutionContext("fs", emptyMap(), 0, null);

    @Test
    void test_extension_decides_forwarded_and_writer_options()
    {
        List<String> read = names(catalog.getTableOptions(context, "fs", QualifiedName.of("/data/orders.json"), List.of()), OptionScope.READ);
        assertEquals(List.of("format", "jsonPath", "unpivot", "unpivotKey", "batch_size"), read);

        List<String> write = names(catalog.getTableOptions(context, "fs", QualifiedName.of("/data/orders.json"), List.of()), OptionScope.INSERT);
        assertEquals(List.of("format", "prettyPrint"), write);

        assertEquals(List.of("format", "columnSeparator", "escapeChar"), names(catalog.getTableOptions(context, "fs", QualifiedName.of("/data/orders.csv"), List.of()), OptionScope.SELECT_INTO));
    }

    @Test
    void test_format_option_overrides_extension()
    {
        List<Option> written = List.of(new Option(QualifiedName.of("format"), new LiteralStringExpression("xml")));
        List<String> read = names(catalog.getTableOptions(context, "fs", QualifiedName.of("/data/orders.json"), written), OptionScope.READ);
        assertEquals(List.of("format", "xmlPath", "xmlColumns", "batch_size"), read);
        // xml is not a write format, so the extension decides the writer
        assertEquals(List.of("format", "prettyPrint"), names(catalog.getTableOptions(context, "fs", QualifiedName.of("/data/orders.json"), written), OptionScope.INSERT));
    }

    @Test
    void test_unknown_format_gives_a_hint()
    {
        List<OptionInfo> options = catalog.getTableOptions(context, "fs", QualifiedName.of("/data/orders.data"), List.of());
        List<String> read = names(options, OptionScope.READ);
        assertEquals(List.of("format"), read);
        OptionInfo format = options.get(0);
        assertEquals(Set.of(OptionScope.READ), format.getScopes());
        assertTrue(format.getDescription()
                .contains("`json` (`openjson`): *jsonPath*, *unpivot*"), format.getDescription());
        assertTrue(format.getDomain()
                .isClosed());
        assertFalse(names(options, OptionScope.INSERT).contains("prettyPrint"));
    }

    private static List<String> names(List<OptionInfo> options, OptionScope scope)
    {
        return options.stream()
                .filter(o -> o.getScopes()
                        .contains(scope))
                .map(o -> o.getName()
                        .toDotDelimited())
                .toList();
    }
}
