package se.kuseman.payloadbuilder.api.catalog;

import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * The values an option accepts. Three shapes:
 * <ul>
 * <li>Closed: only the listed {@link #getValues() values} are valid, for example an option backed by an enum ({@link #of(Class)}).</li>
 * <li>Open with suggestions: the listed values are known and common, but other values of {@link #getType() type} are valid too ({@link #withSuggestions(DomainValue...)}), as described by
 * {@link #getDescription()}.</li>
 * <li>Free: any value of {@link #getType() type}, as described by {@link #getDescription()} ({@link #of(ResolvedType, String)}).</li>
 * </ul>
 * Editors complete the listed values and show the description for the rest. {@link #getType()} tells how a value is written, a {@code String} value is quoted.
 */
public final class ValueDomain
{
    /** Any value, no description. */
    public static final ValueDomain ANY = new ValueDomain(ResolvedType.ANY, List.of(), false, "");

    private final ResolvedType type;
    private final List<DomainValue> values;
    private final boolean closed;
    private final String description;

    private ValueDomain(ResolvedType type, List<DomainValue> values, boolean closed, String description)
    {
        this.type = requireNonNull(type, "type");
        this.values = List.copyOf(requireNonNull(values, "values"));
        this.closed = closed;
        this.description = Objects.toString(description, "");
        if (closed
                && this.values.isEmpty())
        {
            throw new IllegalArgumentException("A closed domain must have values");
        }
    }

    /** A free domain of provided type. */
    public static ValueDomain of(ResolvedType type)
    {
        return new ValueDomain(type, List.of(), false, "");
    }

    /** A free domain of provided type with a description (markdown) of what to write. */
    public static ValueDomain of(ResolvedType type, String description)
    {
        return new ValueDomain(type, List.of(), false, description);
    }

    /** A closed {@code String} domain from the constants of provided enum. */
    public static <E extends Enum<E> & IDomainValue> ValueDomain of(Class<E> enumClass)
    {
        List<DomainValue> values = Arrays.stream(enumClass.getEnumConstants())
                .map(e -> new DomainValue(e.getDomainValue(), e.getDomainDescription()))
                .toList();
        return new ValueDomain(ResolvedType.STRING, values, true, "");
    }

    /** A closed domain of provided type and values. */
    public static ValueDomain closed(ResolvedType type, DomainValue... values)
    {
        return new ValueDomain(type, Arrays.asList(values), true, "");
    }

    /** Returns an open copy of this domain with provided values appended as suggestions. */
    public ValueDomain withSuggestions(DomainValue... suggestions)
    {
        List<DomainValue> result = new ArrayList<>(values);
        result.addAll(Arrays.asList(suggestions));
        return new ValueDomain(type, result, false, description);
    }

    /** Returns a copy of this domain with provided description (markdown). */
    public ValueDomain withDescription(String description)
    {
        return new ValueDomain(type, values, closed, description);
    }

    /** Type of the values. A {@code String} value is written quoted. */
    public ResolvedType getType()
    {
        return type;
    }

    /** The known values. For a closed domain, the only valid ones. */
    public List<DomainValue> getValues()
    {
        return values;
    }

    /** True if only {@link #getValues()} are valid. */
    public boolean isClosed()
    {
        return closed;
    }

    /** Description (markdown) of the values beyond the listed ones. Empty when there is none. */
    public String getDescription()
    {
        return description;
    }

    /** Returns the listed value equal to provided value ignoring case, or null. */
    public DomainValue find(String value)
    {
        if (value == null)
        {
            return null;
        }
        for (DomainValue v : values)
        {
            if (v.getValue()
                    .equalsIgnoreCase(value))
            {
                return v;
            }
        }
        return null;
    }

    @Override
    public int hashCode()
    {
        return type.hashCode();
    }

    @Override
    public boolean equals(Object obj)
    {
        if (obj == this)
        {
            return true;
        }
        else if (obj instanceof ValueDomain that)
        {
            return type.equals(that.type)
                    && values.equals(that.values)
                    && closed == that.closed
                    && description.equals(that.description);
        }
        return false;
    }

    @Override
    public String toString()
    {
        return (closed ? "closed "
                : "") + type
                + (values.isEmpty() ? ""
                        : " " + values);
    }
}
