package se.kuseman.payloadbuilder.catalog.http;

import java.io.IOException;
import java.util.List;

import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;

import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.TupleIterator;

/** Transformer that transforms a http response into a tuple iterator */
public interface IResponseTransformer
{
    /** Returns true if this transformer can handle provided request/response. */
    boolean canHandle(HttpUriRequestBase request, ClassicHttpResponse response);

    /** Transform provided request/response to a {@link TupleIterator}. This method is responsible of closing the stream when complete. */
    TupleIterator transform(HttpUriRequestBase request, ClassicHttpResponse response, IExecutionContext context, List<Option> options) throws IOException;

    /**
     * Returns the options this transformer reads from the table source options, for documentation and editor completion.
     *
     * @param context Execution context
     * @param accept The content type of the written {@code Accept} header, or null when there is none. A transformer that won't handle that type returns no options.
     * @param options Options written so far
     */
    default List<OptionInfo> getOptions(IExecutionContext context, ContentType accept, List<Option> options)
    {
        return List.of();
    }
}
