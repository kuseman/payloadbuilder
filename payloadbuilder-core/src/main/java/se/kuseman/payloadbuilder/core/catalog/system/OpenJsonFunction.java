package se.kuseman.payloadbuilder.core.catalog.system;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.tuple.Pair;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonToken;

import se.kuseman.payloadbuilder.api.catalog.Column;
import se.kuseman.payloadbuilder.api.catalog.Column.Type;
import se.kuseman.payloadbuilder.api.catalog.IDomainValue;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.Schema;
import se.kuseman.payloadbuilder.api.catalog.TableFunctionInfo;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.ObjectTupleVector;
import se.kuseman.payloadbuilder.api.execution.TupleIterator;
import se.kuseman.payloadbuilder.api.execution.TupleVector;
import se.kuseman.payloadbuilder.api.execution.ValueVector;
import se.kuseman.payloadbuilder.api.expression.IExpression;

/** TVF for opening a json argument and transform into a {@link TupleIterator} */
class OpenJsonFunction extends TableFunctionInfo
{
    static final String DEFAULT_KEY_COLUMN = "Key";
    static final String VALUE_COLUMN = "Value";

    /** Unpivot styles. Turns each field of the target object (or item of the target array) into a row */
    enum Unpivot implements IDomainValue
    {
        VALUES(false, "One row per value. Object values are expanded into columns. The keys are dropped. Same result as if the object was an array of its values."),
        ENTRIES(true, "Like `values` but with a key column first."),
        KEYVALUE(true, "Two columns, the key column and *Value*, where *Value* is the whole value in one cell (like MSSQL `OPENJSON` without a `WITH` clause).");

        private final boolean includeKey;
        private final String description;

        Unpivot(boolean includeKey, String description)
        {
            this.includeKey = includeKey;
            this.description = description;
        }

        @Override
        public String getDomainDescription()
        {
            return description;
        }
    }

    static final OptionInfo JSONPATH = OptionInfo.of("jsonPath", ValueDomain.of(ResolvedType.STRING, "A slash delimited path, for example `'/path/to/rows'`."),
            "A path (slash delimited) in the json from where to build rows. Note! This is NOT regular JsonPath but rather a very primitive variant that digs down through JSON objects until "
                                                                                                                                                                + "destination is found.");
    static final OptionInfo UNPIVOT = OptionInfo.of(
            "unpivot", ValueDomain.of(Unpivot.class),
            "Turns each field of the target JSON Object into a row. Useful when the object's keys are data (ids, order numbers, dates) rather than field names, "
                                                      + "which otherwise results in one wide row with one column per key. Applies to the object at the root, or at *jsonPath* when set. When the "
                                                      + "target is a JSON Array the key is the item's 0-based index.");
    static final OptionInfo UNPIVOTKEY = OptionInfo
            .of("unpivotKey", ValueDomain.of(ResolvedType.STRING, "Name of the key column."), "Name of the key column. Only allowed with *unpivot* `entries` or `keyvalue`, and cannot be *Value*.")
            .withDefaultValue("'" + DEFAULT_KEY_COLUMN + "'");
    private static final List<OptionInfo> OPTIONS = List.of(JSONPATH, UNPIVOT, UNPIVOTKEY, OptionInfo.BATCH_SIZE);

    public OpenJsonFunction()
    {
        super("openjson");
    }

    @Override
    public Arity arity()
    {
        return Arity.ONE;
    }

    @Override
    public List<OptionInfo> getOptions(IExecutionContext context, String catalogAlias, List<IExpression> arguments, List<Option> options)
    {
        return OPTIONS;
    }

    private Pair<Closeable, JsonParser> getParser(ValueVector value) throws IOException
    {
        if (value.type()
                .getType() == Type.Any)
        {
            // See if we have a wrapped reader/inputstram. Some catalogs can wrap a lazy reader for a file etc.
            Object obj = value.getAny(0);
            if (obj instanceof Reader r)
            {
                return Pair.of(r, IsJsonFunction.MAPPER.createParser(r));
            }
            else if (obj instanceof InputStream is)
            {
                // Jackson determines encoding based on BOM
                return Pair.of(is, IsJsonFunction.MAPPER.createParser(is));
            }
        }

        return Pair.of(null, IsJsonFunction.MAPPER.createParser(value.valueAsString(0)));
    }

    @Override
    public TupleIterator execute(IExecutionContext context, String catalogAlias, List<IExpression> arguments, FunctionData data)
    {
        final ValueVector value = arguments.get(0)
                .eval(context);

        String jsonPath = JSONPATH.evalString(context, data.getOptions());
        JsonPointer pathPointer = jsonPath != null ? JsonPointer.compile(jsonPath)
                : null;

        int batchSize = context.getBatchSize(data.getOptions());

        Unpivot unpivot = UNPIVOT.evalEnum(context, data.getOptions(), Unpivot.class);

        String keyColumn = UNPIVOTKEY.evalString(context, data.getOptions());
        if (keyColumn != null)
        {
            if (unpivot == null
                    || !unpivot.includeKey)
            {
                throw new IllegalArgumentException("Option " + UNPIVOTKEY.getName()
                        .toDotDelimited()
                                                   + " requires option "
                                                   + UNPIVOT.getName()
                                                           .toDotDelimited()
                                                   + " to be 'entries' or 'keyvalue'");
            }
        }
        else
        {
            keyColumn = DEFAULT_KEY_COLUMN;
        }
        if (unpivot != null
                && unpivot.includeKey
                && VALUE_COLUMN.equalsIgnoreCase(keyColumn))
        {
            throw new IllegalArgumentException("Option " + UNPIVOTKEY.getName()
                    .toDotDelimited() + " cannot be '" + keyColumn + "' since it collides with the " + VALUE_COLUMN + " column");
        }

        // Options are validated before this so faulty options are reported regardless of input
        if (value.isNull(0))
        {
            return TupleIterator.EMPTY;
        }

        try
        {
            Pair<Closeable, JsonParser> pair = getParser(value);
            Closeable closable = pair.getKey();
            JsonParser parser = pair.getValue();
            return iterate(context, closable, parser, batchSize, pathPointer, unpivot, keyColumn);
        }
        catch (IOException e)
        {
            throw new RuntimeException("Error creating a JSON parser", e);
        }
    }

    private TupleIterator iterate(IExecutionContext context, Closeable closable, JsonParser parser, int batchSize, JsonPointer pathPointer, Unpivot unpivot, String keyColumn)
    {
        return new TupleIterator()
        {
            TupleVector next;
            boolean pathFound = pathPointer == null;
            boolean insideArray = false;
            /** Set when unpivoting and we are inside the target object */
            boolean insideObject = false;
            /** Index of the next array item, used as key when unpivoting arrays */
            int arrayIndex = 0;
            final boolean includeKey = unpivot != null
                    && unpivot.includeKey;
            boolean endFound = false;
            volatile boolean abort = false;

            Runnable abortListener = () ->
            {
                abort = true;
            };

            {
                context.getSession()
                        .registerAbortListener(abortListener);
            }

            @Override
            public TupleVector next()
            {
                if (next == null)
                {
                    throw new NoSuchElementException();
                }
                TupleVector next = this.next;
                this.next = null;
                return next;
            }

            @Override
            public void close()
            {
                context.getSession()
                        .unregisterAbortListener(abortListener);
                IOUtils.closeQuietly(closable, parser);
            }

            @Override
            public boolean hasNext()
            {
                if (next != null)
                {
                    return true;
                }
                else if (endFound)
                {
                    return false;
                }

                try
                {
                    return setNext();
                }
                catch (IOException e)
                {
                    throw new IllegalArgumentException("Error reading JSON", e);
                }
            }

            @SuppressWarnings("unchecked")
            private boolean setNext() throws IOException
            {
                // First stream until we find path pointer
                if (!pathFound)
                {
                    while (!pathFound
                            && parser.nextToken() != null)
                    {
                        if (abort)
                        {
                            return false;
                        }

                        // We only support pointers to objects/arrays
                        boolean isNestedStart = parser.isExpectedStartArrayToken()
                                || parser.isExpectedStartObjectToken();
                        if (isNestedStart)
                        {
                            JsonPointer currentPath = JsonPointer.forPath(parser.getParsingContext(), false);
                            pathFound = pathPointer.equals(currentPath);
                            // pathToken = parser.currentToken();

                            // Mark that we are inside an array because this token will be lost otherwise
                            if (pathFound
                                    && parser.isExpectedStartArrayToken())
                            {
                                insideArray = true;
                                // Move the parse into the first array item
                                parser.nextToken();
                            }
                        }
                    }

                    // No path found => we're done
                    if (!pathFound)
                    {
                        return false;
                    }
                }

                //@formatter:off
                /*
                 * Object Input:
                 * {
                 *   "key": 123,
                 *   "key2": 456
                 * }
                 *
                 * Result
                 * key   key2
                 * 123   456
                 *
                 * Array object input:
                 * [
                 * {
                 *   "key": 123,
                 *   "key2": 456
                 * },
                 * {
                 *   "key": 1230,
                 *   "key2": 4560
                 * }
                 * ]
                 *
                 * Result
                 * key   key2
                 * 123   456
                 * 1230  4560
                 *
                 * Array scalar input
                 * [
                 *   1,
                 *   2,
                 *   [],
                 *   {}
                 * ]
                 *
                 * Result
                 *
                 * value
                 * 1,
                 * 2,
                 * [],
                 * {}
                 *
                 * Unpivot (option unpivot = 'entries') object input:
                 * {
                 *   "1000-01": { "amount": 123 },
                 *   "1000-02": { "amount": 456 }
                 * }
                 *
                 * Result
                 * Key       amount
                 * 1000-01   123
                 * 1000-02   456
                 *
                 * 'values' omits the Key column and 'keyvalue' returns Key and Value columns
                 * where Value is the whole value. Arrays use the item index as key.
                 * Fields named as the key column (ignoring case) are hidden in 'entries'.
                 * Only the first root JSON value is unpivoted, the stream ends after it.
                 *
                 */
                //@formatter:on

                // Start the parser
                if (parser.currentToken() == null)
                {
                    parser.nextToken();
                    if (parser.currentToken() == null)
                    {
                        endFound = true;
                        return false;
                    }
                }

                boolean allMaps = true;
                List<Object> batch = null;
                List<Object> keys = null;

                do
                {
                    if (abort)
                    {
                        return false;
                    }

                    JsonToken currentToken = parser.currentToken();

                    // If we have an end object then we're done
                    // happens if we have a pointer in the middle of a json string
                    // and we have read one object and then end up with the parents end object
                    if (currentToken == JsonToken.END_OBJECT)
                    {
                        endFound = true;
                        break;
                    }

                    if (!insideArray
                            && currentToken == JsonToken.START_ARRAY)
                    {
                        insideArray = true;
                        continue;
                    }
                    // We are done, we reached the end of the top array
                    else if (insideArray
                            && currentToken == JsonToken.END_ARRAY)
                    {
                        endFound = true;
                        break;
                    }
                    // Unpivot the target object, move into it and treat each field as a row
                    else if (unpivot != null
                            && !insideArray
                            && !insideObject
                            && currentToken == JsonToken.START_OBJECT)
                    {
                        insideObject = true;
                        continue;
                    }

                    Object key = null;
                    if (insideObject)
                    {
                        // Current token is the field name, move to the value
                        key = parser.currentName();
                        currentToken = parser.nextToken();
                    }
                    else if (insideArray)
                    {
                        key = arrayIndex++;
                    }

                    allMaps = allMaps
                            && currentToken == JsonToken.START_OBJECT;
                    // Lazy creation of batch
                    if (batch == null)
                    {
                        batch = new ArrayList<>(batchSize);
                        keys = includeKey ? new ArrayList<>(batchSize)
                                : null;
                    }
                    batch.add(parser.readValueAs(Object.class));
                    if (includeKey)
                    {
                        keys.add(key);
                    }

                    // A path pointing to an object yields only that object, don't continue
                    // with the parents following fields
                    if (pathPointer != null
                            && !insideArray
                            && !insideObject)
                    {
                        endFound = true;
                        break;
                    }

                    if (batch.size() >= batchSize)
                    {
                        break;
                    }
                } while (parser.nextToken() != null);

                if (batch == null)
                {
                    endFound = true;
                    return false;
                }

                final boolean maps;
                final List<String> columns = new ArrayList<>();
                if (includeKey)
                {
                    columns.add(keyColumn);
                }
                if (allMaps
                        && unpivot != Unpivot.KEYVALUE)
                {
                    batch.stream()
                            .map(m -> (Map<String, Object>) m)
                            .flatMap(m -> m.keySet()
                                    .stream())
                            .distinct()
                            // Key column wins on collisions
                            .filter(c -> !includeKey
                                    || !keyColumn.equalsIgnoreCase(c))
                            .forEach(columns::add);
                    maps = true;
                }
                else
                {
                    columns.add(VALUE_COLUMN);
                    maps = false;
                }

                final List<Object> theBatch = batch;
                final List<Object> theKeys = keys;
                final Schema schema = new Schema(columns.stream()
                        .map(c -> new Column(c, ResolvedType.of(Type.Any)))
                        .toList());

                next = new ObjectTupleVector(schema, batch.size(), (row, col) ->
                {
                    if (includeKey
                            && col == 0)
                    {
                        return theKeys.get(row);
                    }

                    Object rowValue = theBatch.get(row);

                    if (maps)
                    {
                        String columnName = columns.get(col);
                        return ((Map<String, Object>) rowValue).get(columnName);
                    }

                    return rowValue;
                });

                return true;
            }
        };
    }
}
