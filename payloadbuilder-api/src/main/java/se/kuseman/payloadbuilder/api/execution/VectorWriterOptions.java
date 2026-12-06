package se.kuseman.payloadbuilder.api.execution;

import java.util.List;

import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext.VectorWriterFormat;

/**
 * Declarations of the options the vector writers ({@link IExecutionContext#getVectorWriter(VectorWriterFormat, java.io.OutputStream, List)}) read. A catalog that writes with a vector writer returns
 * them from its table options for its sinks.
 *
 * @since 1.19.0
 */
public final class VectorWriterOptions
{
    /** Column separator of the CSV writer. {@code separatorChar} is accepted as an alias. */
    public static final OptionInfo CSV_COLUMN_SEPARATOR = OptionInfo
            .of("columnSeparator", ValueDomain.of(ResolvedType.STRING, "A single character, for example `';'`."), "The character that separates the columns.")
            .withScopes(OptionScope.INSERT, OptionScope.SELECT_INTO)
            .withDefaultValue("','");
    /** Escape character of the CSV writer. */
    public static final OptionInfo CSV_ESCAPE_CHAR = OptionInfo.of("escapeChar", ValueDomain.of(ResolvedType.STRING, "A single character."), "The character that escapes special characters.")
            .withScopes(OptionScope.INSERT, OptionScope.SELECT_INTO)
            .withDefaultValue("'\\'");
    /** Pretty print of the JSON writer. */
    public static final OptionInfo JSON_PRETTY_PRINT = OptionInfo.of("prettyPrint", ValueDomain.of(ResolvedType.BOOLEAN), "Writes indented JSON.")
            .withScopes(OptionScope.INSERT, OptionScope.SELECT_INTO)
            .withDefaultValue("false");

    private VectorWriterOptions()
    {
    }

    /** Returns the options the writer of provided format reads. */
    public static List<OptionInfo> of(VectorWriterFormat format)
    {
        return switch (format)
        {
            case CSV -> List.of(CSV_COLUMN_SEPARATOR, CSV_ESCAPE_CHAR);
            case JSON -> List.of(JSON_PRETTY_PRINT);
            case TEXT -> List.of();
        };
    }
}
