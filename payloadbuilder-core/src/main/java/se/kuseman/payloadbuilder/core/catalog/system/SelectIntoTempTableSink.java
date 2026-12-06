package se.kuseman.payloadbuilder.core.catalog.system;

import static java.util.Collections.unmodifiableList;

import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Column;
import se.kuseman.payloadbuilder.api.catalog.CompileException;
import se.kuseman.payloadbuilder.api.catalog.IDatasink;
import se.kuseman.payloadbuilder.api.catalog.Index;
import se.kuseman.payloadbuilder.api.catalog.Index.ColumnsType;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.TupleIterator;
import se.kuseman.payloadbuilder.api.execution.TupleVector;
import se.kuseman.payloadbuilder.api.execution.ValueVector;
import se.kuseman.payloadbuilder.api.execution.vector.ITupleVectorBuilder;
import se.kuseman.payloadbuilder.api.expression.IExpression;
import se.kuseman.payloadbuilder.core.QueryException;
import se.kuseman.payloadbuilder.core.execution.QuerySession;
import se.kuseman.payloadbuilder.core.execution.TemporaryTable;

/** Sink for inserting into temporary tables. */
class SelectIntoTempTableSink implements IDatasink
{
    static final OptionInfo INDICES = OptionInfo
            .of("indices", ValueDomain.of(ResolvedType.array(ResolvedType.array(Column.Type.String)), "A constant array of arrays with column names, for example `[['col1'], ['col2', 'col3']]`."),
                    "Indices to create on the temporary table, one array of columns per index.")
            .withScopes(OptionScope.SELECT_INTO);
    static final OptionInfo CACHEPREFIX = OptionInfo
            .of("cachePrefix", ValueDomain.of(ResolvedType.STRING, "An expression that is prepended to the table name to form the cache key."),
                    "Prefix of the cache key when the temporary table is cached. Requires *cacheTtl*.")
            .withScopes(OptionScope.SELECT_INTO);
    static final OptionInfo CACHETTL = OptionInfo
            .of("cacheTtl", ValueDomain.of(ResolvedType.STRING, "An ISO-8601 duration, see `java.time.Duration#parse`, for example `'PT10M'`."),
                    "Caches the temporary table for this long. A cached table is reused by later queries instead of being built again.")
            .withScopes(OptionScope.SELECT_INTO);
    static final List<OptionInfo> OPTIONS = List.of(INDICES, CACHEPREFIX, CACHETTL);
    private final QualifiedName table;
    private final List<Index> indices;
    private final IExpression cachePrefixExpression;
    private final IExpression cacheTtlExpression;

    SelectIntoTempTableSink(QualifiedName table, List<Option> options, boolean selectInto)
    {
        this.table = table;
        OptionsData optionsData = getOptionsData(table, options);
        this.indices = optionsData.indices;
        this.cachePrefixExpression = optionsData.cachePrefixExpression;
        this.cacheTtlExpression = optionsData.cacheTtlExpression;

        if (cachePrefixExpression != null
                && cacheTtlExpression == null)
        {
            throw new IllegalArgumentException("CacheTTL hint is mandatory to enable cache on temporary table: #" + table.extract(1));
        }

        if (!selectInto)
        {
            throw new IllegalArgumentException("Insert into is not supported");
        }
    }

    @Override
    public void execute(IExecutionContext context, Supplier<TupleIterator> input)
    {
        // Strip the # prefix, we don't want that when looking up tables
        QualifiedName table = this.table.extract(1)
                .toLowerCase();

        // Find out if result should be cached
        QualifiedName cacheName = null;
        Duration cacheTtl = null;

        if (cacheTtlExpression != null)
        {
            ValueVector vector;
            if (cachePrefixExpression != null)
            {
                vector = cachePrefixExpression.eval(TupleVector.CONSTANT, context);
                if (vector.isNull(0))
                {
                    throw new QueryException("Cache prefix expression: " + cachePrefixExpression + " evaluated to null");
                }
                cacheName = table.prepend(vector.valueAsString(0));
            }
            else
            {
                cacheName = table;
            }

            vector = cacheTtlExpression.eval(TupleVector.CONSTANT, context);

            try
            {
                cacheTtl = vector.isNull(0) ? null
                        : Duration.parse(String.valueOf(vector.valueAsObject(0)));
            }
            catch (DateTimeParseException e)
            {
                throw new IllegalArgumentException(String.valueOf(vector.valueAsObject(0)) + " cannot be parsed as a Duration. See java.time.Duration#parse");
            }
        }

        Supplier<TemporaryTable> tempTableSupplier = () ->
        {
            // Always materialise through TupleVectorBuilder rather than using PlanUtils.concat directly.
            // PlanUtils.concat has a single-batch fast-path that returns the raw TupleVector as-is.
            // For a TableScan that raw vector is an anonymous inner class (TableScan$1$1) holding
            // a strong reference to its outer iterator (TableScan$1) and through that to the
            // ExecutionContext → QuerySession → temporaryTables chain. Storing that in
            // TemporaryTable.vector retains the entire chain for the cached entry's lifetime.
            TupleIterator it = input.get();
            try
            {
                ITupleVectorBuilder builder = context.getVectorFactory()
                        .getTupleVectorBuilder(0);
                while (it.hasNext())
                {
                    builder.append(it.next());
                }
                return new TemporaryTable(builder.build(), indices);
            }
            finally
            {
                it.close();
            }
        };
        TemporaryTable temporaryTable;
        if (cacheTtl != null)
        {
            temporaryTable = ((QuerySession) context.getSession()).getTempTableCache()
                    .computIfAbsent(cacheName, cacheTtl, tempTableSupplier);
        }
        else
        {
            temporaryTable = tempTableSupplier.get();
        }

        // Lenient when we have cache, then we overwrite
        ((QuerySession) context.getSession()).setTemporaryTable(table, temporaryTable, cacheTtl != null);
    }

    public List<Index> getIndices()
    {
        return indices;
    }

    private record OptionsData(List<Index> indices, IExpression cachePrefixExpression, IExpression cacheTtlExpression)
    {
    }

    private static OptionsData getOptionsData(QualifiedName table, List<Option> options)
    {
        IExpression cachePrefixExpression = null;
        IExpression cacheTtlExpression = null;
        List<Index> indices = new ArrayList<>();
        for (Option option : options)
        {
            QualifiedName qname = option.getOption();
            IExpression expression = option.getValueExpression();

            if (INDICES.matches(qname))
            {
                if (!expression.isConstant())
                {
                    throw new CompileException("Indices option must be constant. Table: " + table.extract(1));
                }
                else if (!expression.getType()
                        .equals(ResolvedType.array(ResolvedType.array(Column.Type.String))))
                {
                    throw new CompileException("Indices option must be of type Array<Array<String>>. Table: " + table.extract(1));
                }

                ValueVector vector = expression.eval(null);
                ValueVector array = vector.getArray(0);
                int size = array.size();
                for (int i = 0; i < size; i++)
                {
                    if (array.isNull(i))
                    {
                        continue;
                    }
                    ValueVector columnsVector = array.getArray(i);
                    int columnsSize = columnsVector.size();
                    if (columnsSize <= 0)
                    {
                        continue;
                    }
                    List<String> columns = new ArrayList<>(columnsSize);
                    for (int j = 0; j < columnsSize; j++)
                    {
                        if (columnsVector.isNull(j))
                        {
                            continue;
                        }
                        columns.add(columnsVector.getString(j)
                                .toString());
                    }
                    indices.add(new Index(table, columns, ColumnsType.ALL));
                }
            }
            else if (CACHEPREFIX.matches(qname))
            {
                cachePrefixExpression = option.getValueExpression();
            }
            else if (CACHETTL.matches(qname))
            {
                cacheTtlExpression = option.getValueExpression();
            }
        }
        return new OptionsData(unmodifiableList(indices), cachePrefixExpression, cacheTtlExpression);
    }
}
