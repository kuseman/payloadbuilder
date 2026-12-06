package se.kuseman.payloadbuilder.core.catalog.system;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Catalog;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;

/** Test of the option declarations in the system catalog */
class OptionDeclarationsTest
{
    private final Catalog catalog = SystemCatalog.get();

    @Test
    void test_openjson()
    {
        List<OptionInfo> options = catalog.getTableFunction("openjson")
                .getOptions(null, Catalog.SYSTEM_CATALOG_ALIAS, List.of(), List.of());
        assertEquals(List.of("jsonPath", "unpivot", "unpivotKey", "batch_size"), names(options));

        OptionInfo unpivot = options.get(1);
        assertTrue(unpivot.getDomain()
                .isClosed());
        assertEquals(List.of("values", "entries", "keyvalue"), unpivot.getDomain()
                .getValues()
                .stream()
                .map(v -> v.getValue())
                .toList());
        assertTrue(unpivot.getDomain()
                .getValues()
                .stream()
                .allMatch(v -> !v.getDescription()
                        .isBlank()));
        assertEquals("'Key'", options.get(2)
                .getDefaultValue());
    }

    @Test
    void test_opencsv_openxml()
    {
        assertEquals(List.of("columnSeparator", "columnHeaders", "batch_size"), names(catalog.getTableFunction("opencsv")
                .getOptions(null, Catalog.SYSTEM_CATALOG_ALIAS, List.of(), List.of())));
        assertEquals(List.of("xmlPath", "xmlColumns", "batch_size"), names(catalog.getTableFunction("openxml")
                .getOptions(null, Catalog.SYSTEM_CATALOG_ALIAS, List.of(), List.of())));
    }

    @Test
    void test_temporary_table_options()
    {
        List<OptionInfo> options = catalog.getTableOptions(null, Catalog.SYSTEM_CATALOG_ALIAS, QualifiedName.of("#", "temp"), List.of());
        assertEquals(List.of("indices", "cachePrefix", "cacheTtl"), names(options));
        assertTrue(options.stream()
                .allMatch(o -> o.getScopes()
                        .equals(Set.of(OptionScope.SELECT_INTO))));
        assertEquals(options, catalog.getTableOptions(null, Catalog.SYSTEM_CATALOG_ALIAS, QualifiedName.EMPTY, List.of()));
        assertEquals(List.of(), catalog.getTableOptions(null, Catalog.SYSTEM_CATALOG_ALIAS, QualifiedName.of("tables"), List.of()));
    }

    private static List<String> names(List<OptionInfo> options)
    {
        return options.stream()
                .map(o -> o.getName()
                        .toDotDelimited())
                .toList();
    }
}
