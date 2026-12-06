package se.kuseman.payloadbuilder.catalog.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;

/** Test of {@link JdbcCatalog#getTableOptions} */
class JdbcTableOptionsTest
{
    @Test
    void test_options()
    {
        JdbcCatalog catalog = new JdbcCatalog();
        try
        {
            List<OptionInfo> options = catalog.getTableOptions(null, "jdbc", QualifiedName.of("dbo", "customers"), List.of());
            assertEquals(List.of("projection", "tableHints", "column.<column>.plbtype", "batch_size", "column.<column>.declaration"), options.stream()
                    .map(o -> o.getName()
                            .toDotDelimited())
                    .toList());

            assertTrue(JdbcOptions.COLUMN_PLBTYPE.matches(QualifiedName.of("column", "purchaseLimit", "PLBTYPE")));
            assertTrue(JdbcOptions.COLUMN_PLBTYPE.getDomain()
                    .isClosed());
            assertTrue(JdbcOptions.COLUMN_PLBTYPE.getDomain()
                    .find("float") != null);
            assertEquals(Set.of(OptionScope.INSERT, OptionScope.SELECT_INTO), JdbcOptions.COLUMN_DECLARATION.getScopes());

            assertEquals(List.of("column.<column>.plbtype", "batch_size"), catalog.getTableFunction("query")
                    .getOptions(null, "jdbc", List.of(), List.of())
                    .stream()
                    .map(o -> o.getName()
                            .toDotDelimited())
                    .toList());
        }
        finally
        {
            catalog.close();
        }
    }
}
