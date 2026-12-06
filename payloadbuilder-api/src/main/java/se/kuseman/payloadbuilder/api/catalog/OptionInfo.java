package se.kuseman.payloadbuilder.api.catalog;

import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.ValueVector;

/**
 * Declaration of an option (WITH) that a table, table valued function or sink accepts. Used by editors to complete and document options, and by the implementation to read them:
 *
 * <pre>
 * static final OptionInfo UNPIVOT = OptionInfo.of("unpivot", ValueDomain.of(Unpivot.class), "Turns each field of the target object into a row");
 * ...
 * Unpivot unpivot = UNPIVOT.evalEnum(context, data.getOptions(), Unpivot.class);
 * </pre>
 *
 * <p>
 * A name part written as {@code <placeholder>} matches any single part, for example {@code header.<name>} matches {@code header."Content-Type"}.
 * </p>
 *
 * @see TableFunctionInfo#getOptions()
 * @see Catalog#getTableOptions(IExecutionContext, String, QualifiedName)
 */
public final class OptionInfo
{
    /** The batch size of the vectors a table source produces. Shared definition for catalogs and functions that support it. */
    public static final OptionInfo BATCH_SIZE = OptionInfo
            .of(IExecutionContext.BATCH_SIZE.toDotDelimited(), ValueDomain.of(ResolvedType.INT),
                    "Number of rows in each batch read from the source. Defaults to " + IExecutionContext.DEFAULT_BATCH_SIZE + ".")
            .withDefaultValue(String.valueOf(IExecutionContext.DEFAULT_BATCH_SIZE));

    /**
     * Turns off index usage (seek) when the table source is joined. Handled by the query planner for every table source, regardless of catalog, so editors offer it on all table sources and catalogs
     * don't need to declare it.
     */
    public static final OptionInfo FORCE_NO_INDEX = OptionInfo
            .of("forceNoIndex", ValueDomain.of(ResolvedType.BOOLEAN),
                    "Don't use an index (seek) when this table source is joined, even if the join condition matches one. The table source is scanned and joined by hash or loop instead.")
            .withDefaultValue("false");

    private final QualifiedName name;
    private final String description;
    private final ValueDomain domain;
    private final Set<OptionScope> scopes;
    private final String defaultValue;

    private OptionInfo(QualifiedName name, String description, ValueDomain domain, Set<OptionScope> scopes, String defaultValue)
    {
        this.name = requireNonNull(name, "name");
        this.description = Objects.toString(description, "");
        this.domain = requireNonNull(domain, "domain");
        this.scopes = Set.copyOf(requireNonNull(scopes, "scopes"));
        this.defaultValue = defaultValue;
        if (name.size() == 0)
        {
            throw new IllegalArgumentException("name must have at least one part");
        }
        if (this.scopes.isEmpty())
        {
            throw new IllegalArgumentException("scopes must not be empty");
        }
    }

    /** An option accepted in {@link OptionScope#READ}. {@code name} is dot delimited, for example {@code header.<name>}. */
    public static OptionInfo of(String name, ValueDomain domain, String description)
    {
        return new OptionInfo(QualifiedName.of(name.split("\\.")), description, domain, EnumSet.of(OptionScope.READ), null);
    }

    /** An option accepted in {@link OptionScope#READ}. */
    public static OptionInfo of(QualifiedName name, ValueDomain domain, String description)
    {
        return new OptionInfo(name, description, domain, EnumSet.of(OptionScope.READ), null);
    }

    /** Returns a copy of this option that is accepted in provided scopes. */
    public OptionInfo withScopes(OptionScope scope, OptionScope... rest)
    {
        return new OptionInfo(name, description, domain, EnumSet.of(scope, rest), defaultValue);
    }

    /** Returns a copy of this option with a default value, as written in a query. Shown in documentation only. */
    public OptionInfo withDefaultValue(String defaultValue)
    {
        return new OptionInfo(name, description, domain, scopes, defaultValue);
    }

    /** Returns a copy of this option with provided description (markdown). */
    public OptionInfo withDescription(String description)
    {
        return new OptionInfo(name, description, domain, scopes, defaultValue);
    }

    /** Name of the option. Parts written as {@code <placeholder>} match any part. */
    public QualifiedName getName()
    {
        return name;
    }

    /** Description (markdown). Empty when there is none. */
    public String getDescription()
    {
        return description;
    }

    /** The values the option accepts. */
    public ValueDomain getDomain()
    {
        return domain;
    }

    /** Where the option is accepted. */
    public Set<OptionScope> getScopes()
    {
        return scopes;
    }

    /** Default value as written in a query, or null when there is none or it depends on other things. */
    public String getDefaultValue()
    {
        return defaultValue;
    }

    /** True if any name part is a placeholder. */
    public boolean isPattern()
    {
        return name.getParts()
                .stream()
                .anyMatch(OptionInfo::isPlaceholder);
    }

    /** True if provided placeholder part ({@code <name>}). */
    public static boolean isPlaceholder(String part)
    {
        return part.length() > 2
                && part.charAt(0) == '<'
                && part.charAt(part.length() - 1) == '>';
    }

    /** True if provided option name matches this option ignoring case. A placeholder part matches any part. */
    public boolean matches(QualifiedName option)
    {
        if (option == null
                || option.size() != name.size())
        {
            return false;
        }
        List<String> parts = name.getParts();
        List<String> optionParts = option.getParts();
        for (int i = 0; i < parts.size(); i++)
        {
            String part = parts.get(i);
            if (!isPlaceholder(part)
                    && !part.equalsIgnoreCase(optionParts.get(i)))
            {
                return false;
            }
        }
        return true;
    }

    /** Returns the first option in provided list that matches this option, or null. */
    public Option find(List<Option> options)
    {
        for (Option option : options)
        {
            if (matches(option.getOption()))
            {
                return option;
            }
        }
        return null;
    }

    /** Returns all options in provided list that matches this option. Mostly useful for patterns. */
    public List<Option> findAll(List<Option> options)
    {
        List<Option> result = new ArrayList<>();
        for (Option option : options)
        {
            if (matches(option.getOption()))
            {
                result.add(option);
            }
        }
        return result;
    }

    /** Evaluates the first matching option in provided list. Returns null if the option is missing. */
    public ValueVector eval(IExecutionContext context, List<Option> options)
    {
        Option option = find(options);
        return option == null ? null
                : option.getValueExpression()
                        .eval(context);
    }

    /** Evaluates the option as a string. Returns null if the option is missing or null. */
    public String evalString(IExecutionContext context, List<Option> options)
    {
        ValueVector v = eval(context, options);
        return v == null
                || v.isNull(0) ? null
                        : v.valueAsString(0);
    }

    /** Evaluates the option as an int. Returns null if the option is missing or null. */
    public Integer evalInt(IExecutionContext context, List<Option> options)
    {
        ValueVector v = eval(context, options);
        return v == null
                || v.isNull(0) ? null
                        : v.getInt(0);
    }

    /** Evaluates the option as a boolean. Returns null if the option is missing or null. */
    public Boolean evalBoolean(IExecutionContext context, List<Option> options)
    {
        ValueVector v = eval(context, options);
        return v == null
                || v.isNull(0) ? null
                        : v.getBoolean(0);
    }

    /**
     * Evaluates the option as a string and returns the enum constant whose {@link IDomainValue#getDomainValue()} equals it ignoring case. Returns null if the option is missing or null.
     *
     * @throws IllegalArgumentException if the value is not one of the constants
     */
    public <E extends Enum<E> & IDomainValue> E evalEnum(IExecutionContext context, List<Option> options, Class<E> enumClass)
    {
        String value = evalString(context, options);
        if (value == null)
        {
            return null;
        }
        return toEnum(value, enumClass);
    }

    /**
     * Returns the enum constant whose {@link IDomainValue#getDomainValue()} equals provided value ignoring case.
     *
     * @throws IllegalArgumentException if the value is not one of the constants
     */
    public <E extends Enum<E> & IDomainValue> E toEnum(String value, Class<E> enumClass)
    {
        E[] constants = enumClass.getEnumConstants();
        for (E e : constants)
        {
            if (e.getDomainValue()
                    .equalsIgnoreCase(value))
            {
                return e;
            }
        }
        StringBuilder valid = new StringBuilder();
        Arrays.stream(constants)
                .forEach(e -> valid.append(valid.isEmpty() ? ""
                        : ", ")
                        .append('\'')
                        .append(e.getDomainValue())
                        .append('\''));
        throw new IllegalArgumentException("Invalid value for option " + name.toDotDelimited() + ": '" + value + "'. Valid values are: " + valid);
    }

    @Override
    public int hashCode()
    {
        return name.hashCode();
    }

    @Override
    public boolean equals(Object obj)
    {
        if (obj == this)
        {
            return true;
        }
        else if (obj instanceof OptionInfo that)
        {
            return name.equals(that.name)
                    && description.equals(that.description)
                    && domain.equals(that.domain)
                    && scopes.equals(that.scopes)
                    && Objects.equals(defaultValue, that.defaultValue);
        }
        return false;
    }

    @Override
    public String toString()
    {
        return name.toDotDelimited() + " " + domain;
    }
}
