package se.kuseman.payloadbuilder.api.catalog;

import static java.util.Objects.requireNonNull;

import java.util.Objects;

/** A known value of a {@link ValueDomain} with its description. */
public final class DomainValue
{
    private final String value;
    private final String description;

    public DomainValue(String value, String description)
    {
        this.value = requireNonNull(value, "value");
        this.description = Objects.toString(description, "");
    }

    public static DomainValue of(String value, String description)
    {
        return new DomainValue(value, description);
    }

    /** The value as written in a query, without quotes. */
    public String getValue()
    {
        return value;
    }

    /** Description of the value (markdown). Empty when there is none. */
    public String getDescription()
    {
        return description;
    }

    @Override
    public int hashCode()
    {
        return value.hashCode();
    }

    @Override
    public boolean equals(Object obj)
    {
        if (obj == this)
        {
            return true;
        }
        else if (obj instanceof DomainValue that)
        {
            return value.equals(that.value)
                    && description.equals(that.description);
        }
        return false;
    }

    @Override
    public String toString()
    {
        return value;
    }
}
