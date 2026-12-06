package se.kuseman.payloadbuilder.catalog.fs;

import static java.util.stream.Collectors.joining;

import java.util.ArrayList;
import java.util.List;

import org.apache.commons.io.FilenameUtils;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Catalog;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.OptionScope;
import se.kuseman.payloadbuilder.api.catalog.TableFunctionInfo;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext.VectorWriterFormat;
import se.kuseman.payloadbuilder.api.execution.VectorWriterOptions;
import se.kuseman.payloadbuilder.catalog.fs.FilesystemCatalog.Format;

/** Option declarations of the filesystem catalog */
final class FilesystemOptions
{
    static final OptionInfo FORMAT_READ = OptionInfo.of(FilesystemCatalog.FORMAT, ValueDomain.of(Format.class),
            "Format of the file, overrides the detection from the file extension. The file is read by the core table function of the format, which takes options of its own.");
    static final OptionInfo FORMAT_WRITE = OptionInfo
            .of(FilesystemCatalog.FORMAT, ValueDomain.of(VectorWriterFormat.class),
                    "Format to write, overrides the detection from the file extension (`.csv`, `.json`, `.txt`, others are written as text).")
            .withScopes(OptionScope.INSERT, OptionScope.SELECT_INTO);

    private FilesystemOptions()
    {
    }

    /**
     * The options of provided file. When the read format is known (format option or extension) the options of its core table function are included, otherwise the format option describes what each
     * format gives.
     */
    static List<OptionInfo> getOptions(IExecutionContext context, QualifiedName table, List<Option> options)
    {
        String extension = table == null
                || table.size() == 0 ? ""
                        : FilenameUtils.getExtension(table.getLast());

        List<OptionInfo> result = new ArrayList<>();

        // Read
        Format readFormat = evalLenient(() -> FORMAT_READ.evalEnum(context, options, Format.class));
        if (readFormat == null)
        {
            readFormat = Format.from(extension);
        }
        if (readFormat != null)
        {
            result.add(FORMAT_READ);
            result.addAll(forwarded(context, readFormat, options));
        }
        else
        {
            StringBuilder hint = new StringBuilder();
            for (Format format : Format.values())
            {
                List<OptionInfo> functionOptions = forwarded(context, format, options);
                if (!functionOptions.isEmpty())
                {
                    hint.append(System.lineSeparator())
                            .append("- `")
                            .append(format.getDomainValue())
                            .append("` (`")
                            .append(format.systemFunction()
                                    .toLowerCase())
                            .append("`): ")
                            .append(functionOptions.stream()
                                    .map(o -> "*" + o.getName()
                                            .toDotDelimited() + "*")
                                    .collect(joining(", ")));
                }
            }
            result.add(hint.isEmpty() ? FORMAT_READ
                    : FORMAT_READ.withDescription(FORMAT_READ.getDescription() + " The format can't be detected from the file name, write this option to get those options completed:" + hint));
        }

        // Write
        VectorWriterFormat writeFormat = evalLenient(() -> FORMAT_WRITE.evalEnum(context, options, VectorWriterFormat.class));
        if (writeFormat == null)
        {
            writeFormat = switch (extension.toLowerCase())
            {
                case "csv" -> VectorWriterFormat.CSV;
                case "json" -> VectorWriterFormat.JSON;
                default -> VectorWriterFormat.TEXT;
            };
        }
        result.add(FORMAT_WRITE);
        result.addAll(VectorWriterOptions.of(writeFormat));
        return result;
    }

    private static List<OptionInfo> forwarded(IExecutionContext context, Format format, List<Option> options)
    {
        if (context == null
                || context.getSession() == null)
        {
            return List.of();
        }
        TableFunctionInfo function = context.getSession()
                .getSystemCatalog()
                .getTableFunction(format.systemFunction()
                        .toLowerCase());
        if (function == null)
        {
            return List.of();
        }
        String prefix = "*Forwarded to `" + format.systemFunction()
                .toLowerCase() + "`.* ";
        return function.getOptions(context, Catalog.SYSTEM_CATALOG_ALIAS, List.of(), options)
                .stream()
                .map(o -> o.withDescription(prefix + o.getDescription()))
                .toList();
    }

    private static <T> T evalLenient(java.util.function.Supplier<T> supplier)
    {
        try
        {
            return supplier.get();
        }
        catch (RuntimeException e)
        {
            // A value that is invalid or cannot be evaluated here is treated as missing
            return null;
        }
    }
}
