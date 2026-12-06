package se.kuseman.payloadbuilder.catalog.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;

/** Test of {@link KafkaCatalog#getTableOptions} */
class KafkaTableOptionsTest
{
    private final KafkaCatalog catalog = new KafkaCatalog();

    @Test
    void test_topic_options()
    {
        List<OptionInfo> options = catalog.getTableOptions(null, "kafka", QualifiedName.of("topic", "orders"), List.of());
        assertEquals(List.of("start", "end", "mode", "format", "on_error", "poll_timeout", "batch_size", "sort_order", "tail_count"), options.stream()
                .map(o -> o.getName()
                        .toDotDelimited())
                .toList());
        assertEquals(options, catalog.getTableOptions(null, "kafka", QualifiedName.EMPTY, List.of()));
        assertEquals(List.of(), catalog.getTableOptions(null, "kafka", QualifiedName.of("metadata"), List.of()));

        // start: open domain with suggestions, mode: closed enum
        assertFalse(KafkaOptions.START.getDomain()
                .isClosed());
        assertTrue(KafkaOptions.MODE.getDomain()
                .isClosed());
        assertEquals("'batch'", KafkaOptions.MODE.getDefaultValue());
    }
}
