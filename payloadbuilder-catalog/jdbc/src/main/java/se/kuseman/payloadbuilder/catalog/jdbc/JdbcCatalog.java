package se.kuseman.payloadbuilder.catalog.jdbc;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static java.util.Collections.unmodifiableMap;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toMap;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.concurrent.BasicThreadFactory;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.zaxxer.hikari.HikariDataSource;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Catalog;
import se.kuseman.payloadbuilder.api.catalog.Column;
import se.kuseman.payloadbuilder.api.catalog.Column.Type;
import se.kuseman.payloadbuilder.api.catalog.DatasourceData;
import se.kuseman.payloadbuilder.api.catalog.DatasourceData.Projection;
import se.kuseman.payloadbuilder.api.catalog.DatasourceData.ProjectionType;
import se.kuseman.payloadbuilder.api.catalog.IDatasink;
import se.kuseman.payloadbuilder.api.catalog.IDatasource;
import se.kuseman.payloadbuilder.api.catalog.IPredicate;
import se.kuseman.payloadbuilder.api.catalog.ISortItem;
import se.kuseman.payloadbuilder.api.catalog.ISortItem.NullOrder;
import se.kuseman.payloadbuilder.api.catalog.Index;
import se.kuseman.payloadbuilder.api.catalog.InsertIntoData;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.Schema;
import se.kuseman.payloadbuilder.api.catalog.SelectIntoData;
import se.kuseman.payloadbuilder.api.catalog.TableSchema;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.IQuerySession;
import se.kuseman.payloadbuilder.api.execution.ISeekPredicate;
import se.kuseman.payloadbuilder.api.execution.ObjectTupleVector;
import se.kuseman.payloadbuilder.api.execution.TupleIterator;
import se.kuseman.payloadbuilder.api.execution.UTF8String;
import se.kuseman.payloadbuilder.api.expression.IExpression;
import se.kuseman.payloadbuilder.catalog.CredentialsException;
import se.kuseman.payloadbuilder.catalog.jdbc.dialect.DialectProvider;
import se.kuseman.payloadbuilder.catalog.jdbc.dialect.SqlDialect;

/** Jdbc catalog */
public class JdbcCatalog extends Catalog
{
    private static final Logger LOGGER = LoggerFactory.getLogger(JdbcCatalog.class);
    public static final String NAME = "JdbcCatalog";
    public static final String DRIVER_CLASSNAME = "driverclassname";
    public static final String URL = "url";
    public static final String USERNAME = "username";
    public static final String PASSWORD = "password";
    public static final String DATABASE = "database";
    static final QualifiedName PROJECTION = QualifiedName.of("projection");
    static final QualifiedName TABLE_HINTS = QualifiedName.of("tableHints");
    /** Prefix value for column options. */
    static final String COLUMN = "column";
    /** Suffix value for plbtype. When overriding PLB's choice. */
    static final String PLBTYPE = "plbtype";
    /** Suffix value for column declaration. When overriding PLB's choice. */
    static final String DECLARATION = "declaration";

    private final Map<String, DatasourceHolder> dataSourceByURL = new ConcurrentHashMap<>();
    private final ScheduledFuture<?> houseKeepingFuture;

    public JdbcCatalog()
    {
        super(NAME);
        registerFunction(new QueryFunction(this));
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1, BasicThreadFactory.builder()
                .daemon(true)
                .namingPattern("JdbcCatalog-Datasource-housekeeper-%d")
                .build());
        houseKeepingFuture = scheduler.scheduleAtFixedRate(houseKeepingRunnable, 10, 10, TimeUnit.MINUTES);
    }

    @Override
    public List<OptionInfo> getTableOptions(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
    {
        return JdbcOptions.TABLE;
    }

    @Override
    public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
    {
        Schema schema = Schema.EMPTY;
        Projection projection = getOptionProjection(options);
        if (projection != null
                && projection.type() == ProjectionType.COLUMNS)
        {
            schema = new Schema(projection.columns()
                    .stream()
                    .map(p -> new Column(p, ResolvedType.ANY))
                    .toList());
        }
        return new TableSchema(schema, singletonList(new Index(table, emptyList(), Index.ColumnsType.WILDCARD)));
    }

    @Override
    public TableSchema getSystemTableSchema(IQuerySession session, String catalogAlias, QualifiedName table)
    {
        String type = table.getLast();

        if (SYS_TABLES.equalsIgnoreCase(type))
        {
            return new TableSchema(Schema.EMPTY);
        }
        else if (SYS_COLUMNS.equalsIgnoreCase(type))
        {
            return new TableSchema(Schema.EMPTY);
        }
        else if (SYS_FUNCTIONS.equalsIgnoreCase(type))
        {
            return new TableSchema(SYS_FUNCTIONS_SCHEMA);
        }

        return super.getSystemTableSchema(session, catalogAlias, table);
    }

    @Override
    public IDatasource getSystemTableDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
    {
        String type = table.getLast();

        if (SYS_TABLES.equalsIgnoreCase(type))
        {
            return ctx -> getSystemIterator(session, catalogAlias, null, true);
        }
        else if (SYS_COLUMNS.equalsIgnoreCase(type))
        {
            final IExpression tableFilterExpression = data.extractEqualsPredicate(QualifiedName.of(SYS_COLUMNS_TABLE));
            return ctx ->
            {
                String tableFilter = tableFilterExpression != null ? String.valueOf(tableFilterExpression.eval(ctx)
                        .valueAsObject(0))
                        : null;
                return getSystemIterator(session, catalogAlias, tableFilter, false);
            };
        }
        else if (SYS_FUNCTIONS.equalsIgnoreCase(type))
        {
            return ctx -> TupleIterator.singleton(getFunctionsTupleVector(SYS_FUNCTIONS_SCHEMA));
        }

        throw new RuntimeException(type + " is not supported");
    }

    @Override
    public IDatasink getSelectIntoSink(IQuerySession session, String catalogAlias, QualifiedName table, SelectIntoData data)
    {
        return new InsertSink(this, table, catalogAlias, data.getOptions());
    }

    @Override
    public IDatasink getInsertIntoSink(IQuerySession session, String catalogAlias, QualifiedName table, InsertIntoData data)
    {
        return new InsertSink(this, table, catalogAlias, data.getInsertColumns(), data.getOptions());
    }

    @Override
    public IDatasource getScanDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
    {
        return getDataSource(session, catalogAlias, table, null, data);
    }

    @Override
    public IDatasource getSeekDataSource(IQuerySession session, String catalogAlias, ISeekPredicate seekPredicate, DatasourceData data)
    {
        return getDataSource(session, catalogAlias, seekPredicate.getIndex()
                .getTable(), seekPredicate, data);
    }

    @Override
    public void dropTable(IQuerySession session, String catalogAlias, QualifiedName qname, boolean lenient)
    {
        String database = getDatabase(session, catalogAlias);
        SqlDialect dialect = DialectProvider.getDialect(session, catalogAlias);
        String dropTableStatement = dialect.getDropTableStatement(qname, lenient);
        try (Connection con = getPooledConnection(session, catalogAlias))
        {
            if (dialect.usesSchemaAsDatabase())
            {
                con.setSchema(database);
            }
            else
            {
                con.setCatalog(database);
            }

            try (PreparedStatement stm = con.prepareStatement(dropTableStatement))
            {
                stm.execute();
            }
        }
        catch (SQLException e)
        {
            throw new RuntimeException("Error droping table", e);
        }
    }

    private IDatasource getDataSource(IQuerySession session, String catalogAlias, QualifiedName table, ISeekPredicate seekPredicate, DatasourceData data)
    {
        List<IPredicate> predicates = getPredicates(data);
        List<ISortItem> sortItems = getSortItems(data);
        Projection projection = getOptionProjection(data.getOptions());
        // JDBC catalog table hint projection has precedence of over PLB projection
        if (projection == null)
        {
            projection = data.getProjection();
        }
        IExpression tableHintsOption = data.getOptions()
                .stream()
                .filter(o -> JdbcOptions.TABLE_HINTS.matches(o.getOption()))
                .map(Option::getValueExpression)
                .findAny()
                .orElse(null);

        return new JdbcDatasource(this, catalogAlias, table, seekPredicate, projection, predicates, sortItems, tableHintsOption, data.getOptions(), data.getTopCount());
    }

    private Projection getOptionProjection(List<Option> options)
    {
        Option projection = options.stream()
                .filter(o -> JdbcOptions.PROJECTION.matches(o.getOption()))
                .findAny()
                .orElse(null);

        if (projection == null)
        {
            return null;
        }

        String columns = StringUtils.trim(projection.getValueExpression()
                .eval(null)
                .valueAsString(0));

        if ("*".equals(columns))
        {
            return Projection.ALL;
        }

        return Projection.columns(Arrays.stream(StringUtils.split(columns, ','))
                .map(StringUtils::trim)
                .toList());
    }

    private List<IPredicate> getPredicates(DatasourceData data)
    {
        List<IPredicate> pairs = new ArrayList<>();
        if (!data.getPredicates()
                .isEmpty())
        {
            Iterator<IPredicate> it = data.getPredicates()
                    .iterator();
            while (it.hasNext())
            {
                IPredicate pair = it.next();

                if (pair.getType() == IPredicate.Type.UNDEFINED)
                {
                    continue;
                }
                QualifiedName qname = pair.getQualifiedColumn();
                if (qname == null
                        || qname.getParts()
                                .size() > 2)
                {
                    continue;
                }

                pairs.add(pair);
                it.remove();
            }
        }
        return pairs;
    }

    private List<ISortItem> getSortItems(DatasourceData data)
    {
        List<ISortItem> sortItems = emptyList();
        if (!data.getSortItems()
                .isEmpty()
                && data.getSortItems()
                        .stream()
                        .allMatch(i -> isApplicableSortItem(i)))
        {
            sortItems = new ArrayList<>(data.getSortItems());
            data.getSortItems()
                    .clear();
        }
        return sortItems;
    }

    private boolean isApplicableSortItem(ISortItem item)
    {
        if (item.getNullOrder() != NullOrder.UNDEFINED)
        {
            return false;
        }

        QualifiedName qname = item.getExpression()
                .getQualifiedColumn();
        if (qname == null)
        {
            return false;
        }

        // One part qnames are only supported
        return qname.getParts()
                .size() == 1;
    }

    String getDatabase(IQuerySession session, String catalogAlias)
    {
        String database = session.getCatalogProperty(catalogAlias, JdbcCatalog.DATABASE)
                .valueAsString(0);

        if (isBlank(database))
        {
            throw new IllegalArgumentException("Missing database in catalog properties. Catalog alias: " + catalogAlias);
        }
        return database;
    }

    Connection getPooledConnection(IQuerySession session, String catalogAlias) throws SQLException
    {
        return getConnection(session, catalogAlias, true);
    }

    Connection getInsertConnection(IQuerySession session, String catalogAlias) throws SQLException
    {
        return getConnection(session, catalogAlias, false);
    }

    /** Get connection for provided session/catalog alias */
    private Connection getConnection(IQuerySession session, String catalogAlias, boolean pooled) throws SQLException
    {
        final String driverClassName = session.getCatalogProperty(catalogAlias, JdbcCatalog.DRIVER_CLASSNAME)
                .valueAsString(0);
        final String url = session.getCatalogProperty(catalogAlias, JdbcCatalog.URL)
                .valueAsString(0);
        if (isBlank(url))
        {
            throw new IllegalArgumentException("Missing URL in catalog properties for " + catalogAlias);
        }

        final String username = session.getCatalogProperty(catalogAlias, JdbcCatalog.USERNAME)
                .valueAsString(0);
        final String password = getPassword(session, catalogAlias);
        if (isBlank(username)
                || isBlank(password))
        {
            throw new CredentialsException(catalogAlias, "Missing username/password in catalog properties for " + catalogAlias);
        }

        if (!pooled)
        {
            SqlDialect dialect = DialectProvider.getDialect(url, driverClassName);
            return dialect.createInsertConnection(url, username, password);
        }
        return getPooledConnection(driverClassName, url, username, password, catalogAlias);
    }

    /** Get connection for provided url and user/pass */
    // CSOFF
    private Connection getPooledConnection(String driverClassName, String url, String username, String password, String catalogAlias)
    // CSON
    {
        try
        {
            return dataSourceByURL.compute(url, (k, v) ->
            {
                if (v == null)
                {
                    HikariDataSource ds = new HikariDataSource();
                    if (isNotBlank(driverClassName))
                    {
                        ds.setDriverClassName(driverClassName);
                    }
                    ds.setRegisterMbeans(true);
                    // CSOFF
                    ds.setPoolName((url.length() > 40 ? url.substring(0, 40)
                            : url).replace(':', '_')
                            .replace('=', '_'));
                    // CSON
                    ds.setJdbcUrl(url);
                    ds.setUsername(username);
                    ds.setPassword(password);
                    return new DatasourceHolder(ds);
                }

                // Set user/pass in case they have changed
                v.ds.setUsername(username);
                v.ds.setPassword(password);
                return v;
            })
                    .getConnection();

        }
        catch (SQLException e)
        {
            throw new ConnectionException(catalogAlias, e);
        }
    }

    private static class DatasourceHolder
    {
        final HikariDataSource ds;
        Instant lastAccessTime;

        DatasourceHolder(HikariDataSource ds)
        {
            this.ds = ds;
            this.lastAccessTime = Instant.now();
        }

        Connection getConnection() throws SQLException
        {
            lastAccessTime = Instant.now();
            return ds.getConnection();
        }

        void close()
        {
            try
            {
                ds.close();
            }
            catch (Exception e)
            {
                LOGGER.warn("Error closing datasource", e);
            }
        }
    }

    private Runnable houseKeepingRunnable = () ->
    {
        if (dataSourceByURL.isEmpty())
        {
            return;
        }

        Instant threshold = Instant.now()
                .minus(10, ChronoUnit.MINUTES);

        Iterator<Entry<String, DatasourceHolder>> it = dataSourceByURL.entrySet()
                .iterator();
        while (it.hasNext())
        {
            Entry<String, DatasourceHolder> entry = it.next();
            if (entry.getValue().lastAccessTime.isBefore(threshold))
            {
                entry.getValue()
                        .close();
                it.remove();
            }
        }
    };

    private String getPassword(IQuerySession session, String catalogAlias)
    {
        Object obj = session.getCatalogProperty(catalogAlias, JdbcCatalog.PASSWORD)
                .valueAsObject(0);
        if (obj instanceof String
                || obj instanceof UTF8String)
        {
            return String.valueOf(obj);
        }
        else if (obj instanceof char[])
        {
            return new String((char[]) obj);
        }
        return null;
    }

    private TupleIterator getSystemIterator(IQuerySession session, String catalogAlias, String tableFilter, boolean tables)
    {
        String database = getDatabase(session, catalogAlias);
        SqlDialect dialect = DialectProvider.getDialect(session, catalogAlias);

        Connection connection = null;
        ResultSet rs = null;
        try
        {
            connection = getPooledConnection(session, catalogAlias);
            if (tables)
            {
                rs = connection.getMetaData()
                        .getTables(dialect.usesSchemaAsDatabase() ? null
                                : database,
                                dialect.usesSchemaAsDatabase() ? database
                                        : null,
                                null, null);
            }
            else
            {
                rs = connection.getMetaData()
                        .getColumns(dialect.usesSchemaAsDatabase() ? null
                                : database,
                                dialect.usesSchemaAsDatabase() ? database
                                        : null,
                                tableFilter, null);
            }
            int count = rs.getMetaData()
                    .getColumnCount();
            String[] columns = new String[count];
            int[] ordinals = new int[count];
            int index = tables ? 1
                    : 2;
            for (int i = 0; i < count; i++)
            {
                String columnName = rs.getMetaData()
                        .getColumnName(i + 1);
                if ("TABLE_NAME".equalsIgnoreCase(columnName))
                {
                    columns[0] = tables ? SYS_TABLES_NAME
                            : SYS_COLUMNS_TABLE;
                    ordinals[0] = i + 1;
                }
                else if (!tables
                        && "COLUMN_NAME".equalsIgnoreCase(columnName))
                {
                    columns[1] = SYS_COLUMNS_NAME;
                    ordinals[1] = i + 1;
                }
                else
                {
                    ordinals[index] = i + 1;
                    columns[index++] = columnName;
                }
            }

            Schema plbSchema = new Schema(Arrays.stream(columns)
                    .map(c -> Column.of(c, Type.String))
                    .collect(toList()));

            List<Object[]> rows = new ArrayList<>();
            while (rs.next())
            {
                Object[] values = new Object[count];
                for (int i = 0; i < count; i++)
                {
                    values[i] = rs.getString(ordinals[i]);
                }

                rows.add(values);
            }

            return TupleIterator.singleton(new ObjectTupleVector(plbSchema, rows.size(), (row, col) -> rows.get(row)[col]));
        }
        catch (Exception e)
        {
            JdbcUtils.closeQuiet(connection, null, rs);
            throw new RuntimeException("Error listing tables", e);
        }
    }

    /** Shuts down catalog. Terminating pools etc. */
    @Override
    public void close()
    {
        houseKeepingFuture.cancel(true);

        dataSourceByURL.values()
                .forEach(ds -> ds.close());
    }

    /**
     * A colunm option used in datasource/datasink to modify PLB's choice when reading/writing data.
     *
     * <pre>
     * Is specified in table options on the format: column."some column".&lt;suffix&gt; = 'somevalue'
     * </pre>
     */
    record ColumnOption(String column, Map<String, IExpression> values)
    {
        ColumnOption
        {
            requireNonNull(column);
            values = unmodifiableMap(requireNonNull(values));
        }

        /** Extract a list of {@link ColumnOption} from list of options. */
        static Map<String, ColumnOption> extract(List<Option> options)
        {
            Map<String, Map<String, IExpression>> columnOptions = new HashMap<>();

            for (Option option : options)
            {
                if (!(option.getOption()
                        .size() == 3
                        && JdbcCatalog.COLUMN.equalsIgnoreCase(option.getOption()
                                .getFirst())))
                {
                    continue;
                }

                String column = option.getOption()
                        .getParts()
                        .get(1);
                String suffix = option.getOption()
                        .getParts()
                        .get(2);

                columnOptions.computeIfAbsent(column.toLowerCase(), k -> new HashMap<>())
                        .put(suffix, option.getValueExpression());
            }
            return columnOptions.entrySet()
                    .stream()
                    .map(e -> Pair.of(e.getKey(), new ColumnOption(e.getKey(), e.getValue())))
                    .collect(toMap(p -> p.getKey(), p -> p.getValue()));
        }
    }
}
