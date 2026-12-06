package se.kuseman.payloadbuilder.catalog.kafka;

import java.util.List;
import java.util.Objects;

import se.kuseman.payloadbuilder.api.catalog.DomainValue;
import se.kuseman.payloadbuilder.api.catalog.IDomainValue;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;

/** Parses and holds WITH clause options for Kafka queries */
record KafkaOptions(String start, String end, ExecutionMode mode, Format format, OnError onError, int pollTimeoutMs, int batchSize, SortOrder sortOrder, int tailCount)
{

    private static final String DEFAULT_START = "earliest";
    private static final String DEFAULT_END = "latest";
    private static final int DEFAULT_POLL_TIMEOUT_MS = 1000;

    static final OptionInfo START = OptionInfo.of("start", ValueDomain.of(ResolvedType.STRING, "`'earliest'`, `'latest'`, a numeric offset or an ISO-8601 timestamp.")
            .withSuggestions(DomainValue.of("earliest", "The first record of each partition."), DomainValue.of("latest", "The current end of each partition.")), "Start position of the read.")
            .withDefaultValue("'" + DEFAULT_START + "'");
    static final OptionInfo END = OptionInfo.of("end", ValueDomain.of(ResolvedType.STRING, "`'latest'`, a numeric offset or an ISO-8601 timestamp.")
            .withSuggestions(DomainValue.of("latest", "The current end of each partition.")),
            "End position of the read. In batch mode a resolved end position beyond the partition's current high watermark is clamped to that high watermark.")
            .withDefaultValue("'" + DEFAULT_END + "'");
    static final OptionInfo MODE = OptionInfo.of("mode", ValueDomain.of(ExecutionMode.class), "Execution mode.")
            .withDefaultValue("'batch'");
    static final OptionInfo FORMAT = OptionInfo.of("format", ValueDomain.of(Format.class), "Value deserialization format.")
            .withDefaultValue("'auto'");
    static final OptionInfo ON_ERROR = OptionInfo.of("on_error", ValueDomain.of(OnError.class), "Deserialization error handling.")
            .withDefaultValue("'fail'");
    static final OptionInfo POLL_TIMEOUT = OptionInfo.of("poll_timeout", ValueDomain.of(ResolvedType.INT, "Milliseconds."), "Kafka poll timeout in milliseconds.")
            .withDefaultValue(String.valueOf(DEFAULT_POLL_TIMEOUT_MS));
    static final OptionInfo SORT_ORDER = OptionInfo.of("sort_order", ValueDomain.of(SortOrder.class), "Read order. `newest` is not supported in stream mode.")
            .withDefaultValue("'oldest'");
    static final OptionInfo TAIL_COUNT = OptionInfo.of("tail_count", ValueDomain.of(ResolvedType.INT, "Number of records, must be > 0."),
            "Number of the latest records to scan per partition. Required for `sort_order = 'newest'`, there is no default since it depends on topic size and partition count.");

    /** Options of a topic table source */
    static final List<OptionInfo> TOPIC_OPTIONS = List.of(START, END, MODE, FORMAT, ON_ERROR, POLL_TIMEOUT, OptionInfo.BATCH_SIZE, SORT_ORDER, TAIL_COUNT);

    /** Parse options from WITH clause */
    static KafkaOptions from(IExecutionContext context, List<Option> options)
    {
        ExecutionMode mode = Objects.requireNonNullElse(MODE.evalEnum(context, options, ExecutionMode.class), ExecutionMode.BATCH);
        int batchSize = Objects.requireNonNullElse(OptionInfo.BATCH_SIZE.evalInt(context, options), IExecutionContext.DEFAULT_BATCH_SIZE);
        SortOrder sortOrder = Objects.requireNonNullElse(SORT_ORDER.evalEnum(context, options, SortOrder.class), SortOrder.OLDEST);
        Integer explicitTailCount = TAIL_COUNT.evalInt(context, options);

        // batch_size and tail_count are unrelated concepts (internal chunk size vs. how far back to read), so
        // silently reusing batch_size as a tail_count default is a footgun: sort_order='newest' would quietly cap
        // the read at a value the user never chose. Require it to be explicit instead of guessing.
        if (sortOrder == SortOrder.NEWEST
                && explicitTailCount == null)
        {
            throw new IllegalArgumentException("tail_count must be specified when sort_order='newest' (e.g. tail_count = 1000). It picks how many of the most recent records per "
                                               + "partition to read - there is no safe default since it depends on topic size and partition count.");
        }

        int tailCount = explicitTailCount != null ? explicitTailCount
                : batchSize;

        if (tailCount <= 0)
        {
            throw new IllegalArgumentException("Invalid tail_count: " + tailCount + ". Value must be > 0");
        }

        if (mode == ExecutionMode.STREAM
                && sortOrder == SortOrder.NEWEST)
        {
            throw new IllegalArgumentException("sort_order='newest' is not supported in stream mode");
        }

        String start = Objects.requireNonNullElse(START.evalString(context, options), DEFAULT_START);
        String end = Objects.requireNonNullElse(END.evalString(context, options), DEFAULT_END);
        Format format = Objects.requireNonNullElse(FORMAT.evalEnum(context, options, Format.class), Format.AUTO);
        OnError onError = Objects.requireNonNullElse(ON_ERROR.evalEnum(context, options, OnError.class), OnError.FAIL);
        int pollTimeoutMs = Objects.requireNonNullElse(POLL_TIMEOUT.evalInt(context, options), DEFAULT_POLL_TIMEOUT_MS);

        return new KafkaOptions(start, end, mode, format, onError, pollTimeoutMs, batchSize, sortOrder, tailCount);
    }

    /** Execution mode */
    enum ExecutionMode implements IDomainValue
    {
        BATCH("Bounded read that terminates."),
        STREAM("Continuous read that never terminates.");

        private final String description;

        ExecutionMode(String description)
        {
            this.description = description;
        }

        @Override
        public String getDomainDescription()
        {
            return description;
        }
    }

    /** Value deserialization format */
    enum Format implements IDomainValue
    {
        /** Detect per value: schema-registry wire format, JSON or text */
        AUTO("Detect per value: schema registry wire format, JSON or text."),
        JSON("JSON values."),
        AVRO("Avro values, requires a schema registry."),
        RAW("The raw bytes.");

        private final String description;

        Format(String description)
        {
            this.description = description;
        }

        @Override
        public String getDomainDescription()
        {
            return description;
        }
    }

    /** Error handling strategy for deserialization errors */
    enum OnError implements IDomainValue
    {
        FAIL("Fail the query."),
        SKIP("Skip the record."),
        NULL("Return null for the value.");

        private final String description;

        OnError(String description)
        {
            this.description = description;
        }

        @Override
        public String getDomainDescription()
        {
            return description;
        }
    }

    /** Read order strategy */
    enum SortOrder implements IDomainValue
    {
        OLDEST("Oldest records first."),
        NEWEST("Newest records first, reading the last *tail_count* records per partition. Batch mode only.");

        private final String description;

        SortOrder(String description)
        {
            this.description = description;
        }

        @Override
        public String getDomainDescription()
        {
            return description;
        }
    }
}
