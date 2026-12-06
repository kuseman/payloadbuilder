package se.kuseman.payloadbuilder.catalog.http;

import static java.util.stream.Collectors.joining;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpHeaders;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.DomainValue;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.ValueDomain;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;

/** Option declarations of the http catalog */
final class HttpOptions
{
    private static final ValueDomain CONTENT_TYPES = ValueDomain.of(ResolvedType.STRING, "A media type.")
            .withSuggestions(DomainValue.of("application/json", "JSON, the response is read with `openjson`."), DomainValue.of("text/csv", "CSV, the response is read with `opencsv`."),
                    DomainValue.of("text/xml", "XML, the response is read with `openxml`."));

    static final OptionInfo HEADER = OptionInfo.of("header.<name>", ValueDomain.of(ResolvedType.STRING, "The header value."),
            "Adds a Http header to the request. Each option where the first qualified part equals `header` is added as a request header, for example `header.\"x-tenant\" = 'abc'`.");
    static final OptionInfo HEADER_ACCEPT = OptionInfo.of(QualifiedName.of(HttpCatalog.HEADER, HttpHeaders.ACCEPT), CONTENT_TYPES,
            "The `Accept` header of the request. Decides which core table function that reads the response (when the response has no matching `Content-Type`), and thereby which of its options "
                                                                                                                                   + "that apply.");
    static final OptionInfo HEADER_CONTENT_TYPE = OptionInfo.of(QualifiedName.of(HttpCatalog.HEADER, HttpHeaders.CONTENT_TYPE), CONTENT_TYPES,
            "The `Content-Type` header of the request body. Placeholder values in *bodypattern* are encoded according to it (JSON escaped for `application/json`, otherwise as is).");
    static final OptionInfo METHOD = OptionInfo.of("method", ValueDomain.of(ResolvedType.STRING, "A Http method, case insensitive.")
            .withSuggestions(DomainValue.of("get", ""), DomainValue.of("post", ""), DomainValue.of("put", ""), DomainValue.of("patch", ""), DomainValue.of("delete", "")),
            "The Http method of the request.")
            .withDefaultValue("'get'");
    static final OptionInfo QUERY_PATTERN = OptionInfo.of("querypattern",
            ValueDomain.of(ResolvedType.STRING, "A path and query with `{{column}}` placeholders, for example `'/api/v1/ids/{{id}}'`. Placeholder values are URL encoded."),
            "Appends a dynamic part to the query of the request. A placeholder makes the column available as a predicate or index.");
    static final OptionInfo BODY_PATTERN = OptionInfo.of(
            "bodypattern", ValueDomain.of(ResolvedType.STRING, "A body with `{{column}}` placeholders (mustache)."),
            "Body to send in the request. A placeholder makes the column available as a predicate or index. Placeholder values are encoded according to the `Content-Type` header. If no "
                                                                                                                     + "`Content-Type` header is specified `application/json` is used.");
    static final OptionInfo BODY = OptionInfo.of("body", ValueDomain.of(ResolvedType.STRING, "The body, sent as is."),
            "Body to send. No mustache templating is applied, use expressions/template strings to build dynamic bodies.");
    static final OptionInfo FAIL_ON_NON_200 = OptionInfo
            .of("failonnon200", ValueDomain.of(ResolvedType.BOOLEAN),
                    "Should a non 200 response (or a failed request, ie. connection refused) cause an exception. If false a 0 rows result is returned instead.")
            .withDefaultValue("true");
    static final OptionInfo CONNECT_TIMEOUT = OptionInfo.of("connecttimeout", ValueDomain.of(ResolvedType.INT, "Milliseconds."), "Connect timeout in milliseconds.")
            .withDefaultValue(String.valueOf(HttpCatalog.DEFAULT_CONNECT_TIMEOUT));
    static final OptionInfo RECEIVE_TIMEOUT = OptionInfo.of("receivetimeout", ValueDomain.of(ResolvedType.INT, "Milliseconds."), "Receive (response) timeout in milliseconds.")
            .withDefaultValue(String.valueOf(HttpCatalog.DEFAULT_RECIEVE_TIMEOUT));
    static final OptionInfo PRINT_HEADERS = OptionInfo
            .of("printheaders", ValueDomain.of(ResolvedType.BOOLEAN), "Print the response headers to the session output (same as PRINT statements). Useful when debugging.")
            .withDefaultValue("false");
    static final OptionInfo TRUST_CERTIFICATE = OptionInfo
            .of("trustcertificate", ValueDomain.of(ResolvedType.BOOLEAN),
                    "Trust all server certificates and skip host name verification. Useful when calling HTTPS endpoints with self signed/unknown certificates. Can also be set for all requests of a "
                                                                          + "catalog alias with the catalog property `trustCertificate`, the option "
                                                                          + "takes precedence.\n\n**NOTE! This disables certificate validation, only "
                                                                          + "use against trusted hosts.**")
            .withDefaultValue("false");

    /** Options of a table source */
    static final List<OptionInfo> TABLE_SOURCE = List.of(HEADER_ACCEPT, HEADER_CONTENT_TYPE, HEADER, METHOD, QUERY_PATTERN, BODY_PATTERN, FAIL_ON_NON_200, CONNECT_TIMEOUT, RECEIVE_TIMEOUT,
            PRINT_HEADERS, TRUST_CERTIFICATE);
    /** Options of the query function */
    static final List<OptionInfo> QUERY_FUNCTION = List.of(HEADER_ACCEPT, HEADER_CONTENT_TYPE, HEADER, METHOD, BODY, FAIL_ON_NON_200, CONNECT_TIMEOUT, RECEIVE_TIMEOUT, PRINT_HEADERS,
            TRUST_CERTIFICATE);

    private HttpOptions()
    {
    }

    /**
     * Returns provided own options followed by the options of the core table functions the response is forwarded to. The function depends on the response type, so its options are only returned when
     * an {@code Accept} header is written. Without one, the {@code Accept} option instead documents which options each type gives. Options already present (by name) are not repeated.
     */
    static List<OptionInfo> withForwardedOptions(IExecutionContext context, List<OptionInfo> own, List<IResponseTransformer> transformers, List<Option> options)
    {
        String accept = null;
        try
        {
            accept = HEADER_ACCEPT.evalString(context, options);
        }
        catch (RuntimeException e)
        {
            // An option value that cannot be evaluated here is treated as missing
        }
        ContentType acceptType = accept == null ? null
                : ContentType.parseLenient(accept);

        List<OptionInfo> forwarded = new ArrayList<>();
        StringBuilder hint = new StringBuilder();
        for (IResponseTransformer transformer : transformers)
        {
            if (acceptType == null
                    && transformer instanceof ATableFunctionForwardResponseTransformer forwarding)
            {
                // Response type unknown => describe what each type gives instead of offering all functions options mixed
                List<OptionInfo> functionOptions = forwarding.getOptions(context, forwarding.getContentType(), options);
                if (!functionOptions.isEmpty())
                {
                    hint.append("\n- `")
                            .append(forwarding.getContentType()
                                    .getMimeType())
                            .append("` (`")
                            .append(forwarding.getFunction())
                            .append("`): ")
                            .append(functionOptions.stream()
                                    .map(o -> "*" + o.getName()
                                            .toDotDelimited() + "*")
                                    .collect(joining(", ")));
                }
                continue;
            }
            forwarded.addAll(transformer.getOptions(context, acceptType, options));
        }

        Map<QualifiedName, OptionInfo> result = new LinkedHashMap<>();
        for (OptionInfo option : own)
        {
            if (option == HEADER_ACCEPT
                    && !hint.isEmpty())
            {
                option = option.withDescription(option.getDescription() + "\n\nThe response is read by a core table function that takes options of its own. Write this option to get "
                                                + "those options completed:"
                                                + hint);
            }
            result.put(option.getName()
                    .toLowerCase(), option);
        }
        for (OptionInfo option : forwarded)
        {
            result.putIfAbsent(option.getName()
                    .toLowerCase(), option);
        }
        return List.copyOf(result.values());
    }
}
