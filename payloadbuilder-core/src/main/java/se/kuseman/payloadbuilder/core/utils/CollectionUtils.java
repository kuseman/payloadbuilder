package se.kuseman.payloadbuilder.core.utils;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;

/** Collection utils */
public final class CollectionUtils
{
    private CollectionUtils()
    {
    }

    // NOTE! The varargs methods below iterate the items instead of passing the array on (ie. Arrays.asList(items)).
    // Passing it on gives javac lint warning [varargs] even with @SafeVarargs, while Eclipse reports
    // @SuppressWarnings("varargs") as unnecessary, so a loop is the only form both compilers accept.

    /** Create set from provided items */
    @SafeVarargs
    public static <T> Set<T> asSet(T... items)
    {
        Set<T> result = new HashSet<>(items.length);
        for (T item : items)
        {
            result.add(item);
        }
        return result;
    }

    /** Create set from provided items */
    @SafeVarargs
    public static <T> Set<T> asOrderedSet(T... items)
    {
        Set<T> result = new LinkedHashSet<>(items.length);
        for (T item : items)
        {
            result.add(item);
        }
        return result;
    }
}
