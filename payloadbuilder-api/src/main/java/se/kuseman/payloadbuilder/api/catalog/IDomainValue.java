package se.kuseman.payloadbuilder.api.catalog;

import java.util.Locale;

/**
 * A value in a {@link ValueDomain} backed by an enum. Implement it on an enum to build a domain from it with {@link ValueDomain#of(Class)} and read the option with
 * {@link OptionInfo#evalEnum(se.kuseman.payloadbuilder.api.execution.IExecutionContext, java.util.List, Class)}.
 *
 * <pre>
 * enum Unpivot implements IDomainValue
 * {
 *     VALUES("One row per value"),
 *     ENTRIES("Like values but with a key column first");
 *     ...
 *     public String getDomainDescription() { return description; }
 * }
 * </pre>
 */
public interface IDomainValue
{
    /** Implemented by the enum. */
    String name();

    /** The value as written in a query. Defaults to the lower cased enum name. Values are matched ignoring case. */
    default String getDomainValue()
    {
        return name().toLowerCase(Locale.ROOT);
    }

    /** Description of the value (markdown). */
    default String getDomainDescription()
    {
        return "";
    }
}
