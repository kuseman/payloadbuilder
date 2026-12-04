package se.kuseman.payloadbuilder.api.utils;

import java.util.AbstractMap.SimpleEntry;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/** Map utilities */
public class MapUtils
{
    private MapUtils()
    {
    }

    // NOTE! The varargs methods below iterate the values instead of passing the array on to another method.
    // Passing it on gives javac lint warning [varargs] even with @SafeVarargs, while Eclipse reports
    // @SuppressWarnings("varargs") as unnecessary, so a loop is the only form both compilers accept.

    /** Build map out of entries */
    @SafeVarargs
    public static <K, V> Map<K, V> ofEntries(SimpleEntry<K, V>... values)
    {
        Map<K, V> result = new HashMap<>();
        for (SimpleEntry<K, V> e : values)
        {
            put(result, e);
        }
        return result;
    }

    /** Build a map with kept insertion order out of entries */
    @SafeVarargs
    public static <K, V> Map<K, V> ofEntries(boolean keepInsertOrder, SimpleEntry<K, V>... values)
    {
        Map<K, V> result = keepInsertOrder ? new LinkedHashMap<>()
                : new HashMap<>();
        for (SimpleEntry<K, V> e : values)
        {
            put(result, e);
        }
        return result;
    }

    private static <K, V> void put(Map<K, V> result, SimpleEntry<K, V> e)
    {
        if (result.put(e.getKey(), e.getValue()) != null)
        {
            throw new IllegalStateException(String.format("Duplicate key %s", e.getKey()));
        }
    }

    /** Build entry out of provided key and value */
    public static <K, V> SimpleEntry<K, V> entry(K key, V value)
    {
        return new SimpleEntry<>(key, value);
    }
}
