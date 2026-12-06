package se.kuseman.payloadbuilder.api.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.ValueVector;
import se.kuseman.payloadbuilder.api.expression.IExpression;

/** Test of {@link OptionInfo} and {@link ValueDomain} */
class OptionInfoTest
{
    enum Style implements IDomainValue
    {
        PLAIN,
        FANCY_STYLE
        {
            @Override
            public String getDomainValue()
            {
                return "fancy";
            }

            @Override
            public String getDomainDescription()
            {
                return "Fancy";
            }
        }
    }

    private static final OptionInfo STYLE = OptionInfo.of("style", ValueDomain.of(Style.class), "The style");
    private static final OptionInfo HEADER = OptionInfo.of("header.<name>", ValueDomain.of(ResolvedType.STRING), "A header");

    @Test
    void test_declaration()
    {
        assertEquals(QualifiedName.of("header", "<name>"), HEADER.getName());
        assertTrue(HEADER.isPattern());
        assertFalse(STYLE.isPattern());
        assertEquals(Set.of(OptionScope.READ), STYLE.getScopes());
        assertEquals(Set.of(OptionScope.INSERT, OptionScope.SELECT_INTO), STYLE.withScopes(OptionScope.INSERT, OptionScope.SELECT_INTO)
                .getScopes());
        assertNull(STYLE.getDefaultValue());
        assertEquals("500", OptionInfo.BATCH_SIZE.getDefaultValue());
        assertEquals(QualifiedName.of("batch_size"), OptionInfo.BATCH_SIZE.getName());
        assertEquals(QualifiedName.of("forceNoIndex"), OptionInfo.FORCE_NO_INDEX.getName());
    }

    @Test
    void test_domain_from_enum()
    {
        ValueDomain domain = STYLE.getDomain();
        assertTrue(domain.isClosed());
        assertEquals(ResolvedType.STRING, domain.getType());
        assertEquals(List.of(DomainValue.of("plain", ""), DomainValue.of("fancy", "Fancy")), domain.getValues());
        assertEquals(DomainValue.of("fancy", "Fancy"), domain.find("FANCY"));
        assertNull(domain.find("fancy_style"));
    }

    @Test
    void test_domain_shapes()
    {
        ValueDomain free = ValueDomain.of(ResolvedType.INT, "A number");
        assertFalse(free.isClosed());
        assertTrue(free.getValues()
                .isEmpty());
        assertEquals("A number", free.getDescription());

        ValueDomain open = ValueDomain.of(ResolvedType.STRING, "Offset or timestamp")
                .withSuggestions(DomainValue.of("earliest", "First record"), DomainValue.of("latest", "Last record"));
        assertFalse(open.isClosed());
        assertEquals(2, open.getValues()
                .size());
        assertEquals("Offset or timestamp", open.getDescription());

        ValueDomain closed = ValueDomain.closed(ResolvedType.STRING, DomainValue.of("a", ""));
        assertTrue(closed.isClosed());
        assertThrows(IllegalArgumentException.class, () -> ValueDomain.closed(ResolvedType.STRING));
    }

    @Test
    void test_matches()
    {
        assertTrue(STYLE.matches(QualifiedName.of("STYLE")));
        assertFalse(STYLE.matches(QualifiedName.of("style", "x")));
        assertFalse(STYLE.matches(null));
        assertTrue(HEADER.matches(QualifiedName.of("Header", "Content-Type")));
        assertFalse(HEADER.matches(QualifiedName.of("header")));
        assertFalse(HEADER.matches(QualifiedName.of("other", "Content-Type")));

        Option a = option(QualifiedName.of("header", "a"), ValueVector.literalString("1", 1));
        Option b = option(QualifiedName.of("header", "b"), ValueVector.literalString("2", 1));
        Option c = option(QualifiedName.of("style"), ValueVector.literalString("plain", 1));
        assertEquals(List.of(a, b), HEADER.findAll(List.of(a, c, b)));
        assertEquals(c, STYLE.find(List.of(a, c, b)));
        assertNull(STYLE.find(List.of(a, b)));
    }

    @Test
    void test_eval()
    {
        IExecutionContext context = mock(IExecutionContext.class);
        List<Option> options = List.of(option(QualifiedName.of("Style"), ValueVector.literalString("FANCY", 1)), option(QualifiedName.of("count"), ValueVector.literalInt(10, 1)),
                option(QualifiedName.of("flag"), ValueVector.literalBoolean(true, 1)), option(QualifiedName.of("nothing"), ValueVector.literalNull(ResolvedType.STRING, 1)));

        assertEquals(Style.FANCY_STYLE, STYLE.evalEnum(context, options, Style.class));
        assertEquals(10, OptionInfo.of("count", ValueDomain.of(ResolvedType.INT), "")
                .evalInt(context, options));
        assertEquals(true, OptionInfo.of("flag", ValueDomain.of(ResolvedType.BOOLEAN), "")
                .evalBoolean(context, options));
        assertNull(OptionInfo.of("nothing", ValueDomain.of(ResolvedType.STRING), "")
                .evalString(context, options));
        assertNull(OptionInfo.of("missing", ValueDomain.of(ResolvedType.STRING), "")
                .evalString(context, options));
        assertNull(STYLE.evalEnum(context, List.of(), Style.class));

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> STYLE.evalEnum(context, List.of(option(QualifiedName.of("style"), ValueVector.literalString("ugly", 1))), Style.class));
        assertEquals("Invalid value for option style: 'ugly'. Valid values are: 'plain', 'fancy'", e.getMessage());
    }

    private static Option option(QualifiedName name, ValueVector value)
    {
        IExpression expression = mock(IExpression.class);
        when(expression.eval(any(IExecutionContext.class))).thenReturn(value);
        return new Option(name, expression);
    }
}
