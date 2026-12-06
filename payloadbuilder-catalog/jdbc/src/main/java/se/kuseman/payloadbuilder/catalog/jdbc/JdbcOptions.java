package se.kuseman.payloadbuilder.catalog.jdbc;

import java.util.Arrays;
import java.util.List;

import se.kuseman.payloadbuilder.api.catalog.Column;
import se.kuseman.payloadbuilder.api.catalog.DomainValue;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;

/** Option declarations of the jdbc catalog */
final class JdbcOptions
{
    static final OptionInfo PROJECTION = OptionInfo.of(JdbcCatalog.PROJECTION, ValueDomain.of(ResolvedType.STRING, "Comma separated column names, or `'*'`."),
            "The columns to select in the native query. Takes precedence over the columns PLB finds in the query. Also gives the table a schema with these columns.");
    static final OptionInfo TABLE_HINTS = OptionInfo.of(JdbcCatalog.TABLE_HINTS, ValueDomain.of(ResolvedType.STRING, "Native table hints, for example `'WITH(NOLOCK)'`."),
            "Table hints added to the table part of the native query.");
    static final OptionInfo COLUMN_PLBTYPE = OptionInfo.of(JdbcCatalog.COLUMN + ".<column>." + JdbcCatalog.PLBTYPE, ValueDomain.closed(ResolvedType.STRING, Arrays.stream(Column.Type.values())
            .filter(t -> !t.isComplex())
            .map(t -> DomainValue.of(t.name(), ""))
            .toArray(DomainValue[]::new)), "Overrides the PLB type that the column's values are read as, for example `column.\"purchaseLimit\".plbtype = 'Float'`.");
    static final OptionInfo COLUMN_DECLARATION = OptionInfo
            .of(JdbcCatalog.COLUMN + ".<column>." + JdbcCatalog.DECLARATION, ValueDomain.of(ResolvedType.STRING, "A native column declaration, for example `'CLOB'`."),
                    "Overrides the column declaration PLB generates when it creates the table, for example `column.\"xmlData\".declaration = 'CLOB'`.")
            .withScopes(OptionScope.SELECT_INTO, OptionScope.INSERT);

    /** Options of a table */
    static final List<OptionInfo> TABLE = List.of(PROJECTION, TABLE_HINTS, COLUMN_PLBTYPE, OptionInfo.BATCH_SIZE, COLUMN_DECLARATION);
    /** Options of the query function */
    static final List<OptionInfo> QUERY_FUNCTION = List.of(COLUMN_PLBTYPE, OptionInfo.BATCH_SIZE);

    private JdbcOptions()
    {
    }
}
