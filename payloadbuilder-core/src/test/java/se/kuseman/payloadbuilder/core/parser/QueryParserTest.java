package se.kuseman.payloadbuilder.core.parser;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.List;
import java.util.Random;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Column;
import se.kuseman.payloadbuilder.api.catalog.Column.Type;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.Schema;
import se.kuseman.payloadbuilder.api.catalog.TableSchema;
import se.kuseman.payloadbuilder.api.execution.Decimal;
import se.kuseman.payloadbuilder.api.execution.EpochDateTime;
import se.kuseman.payloadbuilder.api.execution.EpochDateTimeOffset;
import se.kuseman.payloadbuilder.api.execution.ValueVector;
import se.kuseman.payloadbuilder.api.expression.IArithmeticBinaryExpression;
import se.kuseman.payloadbuilder.api.expression.IDatePartExpression;
import se.kuseman.payloadbuilder.api.expression.IExpression;
import se.kuseman.payloadbuilder.core.catalog.TableSourceReference;
import se.kuseman.payloadbuilder.core.expression.ArithmeticBinaryExpression;
import se.kuseman.payloadbuilder.core.expression.AsteriskExpression;
import se.kuseman.payloadbuilder.core.expression.AtTimeZoneExpression;
import se.kuseman.payloadbuilder.core.expression.CastExpression;
import se.kuseman.payloadbuilder.core.expression.DateAddExpression;
import se.kuseman.payloadbuilder.core.expression.DatePartExpression;
import se.kuseman.payloadbuilder.core.expression.LambdaExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralArrayExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralBooleanExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralDateTimeExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralDateTimeOffsetExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralDecimalExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralDoubleExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralFloatExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralIntegerExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralLongExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralNullExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralStringExpression;
import se.kuseman.payloadbuilder.core.expression.UnresolvedColumnExpression;
import se.kuseman.payloadbuilder.core.expression.UnresolvedFunctionCallExpression;
import se.kuseman.payloadbuilder.core.expression.UnresolvedSubQueryExpression;
import se.kuseman.payloadbuilder.core.expression.VariableExpression;
import se.kuseman.payloadbuilder.core.logicalplan.ConstantScan;
import se.kuseman.payloadbuilder.core.logicalplan.ExpressionScan;
import se.kuseman.payloadbuilder.core.logicalplan.Filter;
import se.kuseman.payloadbuilder.core.logicalplan.Join;
import se.kuseman.payloadbuilder.core.logicalplan.Limit;
import se.kuseman.payloadbuilder.core.logicalplan.OperatorFunctionScan;
import se.kuseman.payloadbuilder.core.logicalplan.Projection;
import se.kuseman.payloadbuilder.core.logicalplan.TableFunctionScan;
import se.kuseman.payloadbuilder.core.logicalplan.TableScan;
import se.kuseman.payloadbuilder.core.statement.LogicalInsertIntoStatement;
import se.kuseman.payloadbuilder.core.statement.LogicalSelectStatement;
import se.kuseman.payloadbuilder.core.statement.QueryStatement;
import se.kuseman.payloadbuilder.core.statement.Statement;
import se.kuseman.payloadbuilder.test.VectorTestUtils;

/** Test of {@link QueryParser} */
class QueryParserTest
{
    private static final QueryParser PARSER = new QueryParser();

    private IExpression add(IExpression left, IExpression right)
    {
        return new se.kuseman.payloadbuilder.core.expression.ArithmeticBinaryExpression(se.kuseman.payloadbuilder.api.expression.IArithmeticBinaryExpression.Type.ADD, left, right);
    }

    private IExpression litString(String str)
    {
        return new se.kuseman.payloadbuilder.core.expression.LiteralStringExpression(str);
    }

    private IExpression litInt(int value)
    {
        return new se.kuseman.payloadbuilder.core.expression.LiteralIntegerExpression(value);
    }

    private IExpression ce(String column)
    {
        return new se.kuseman.payloadbuilder.core.expression.UnresolvedColumnExpression(QualifiedName.of(column), -1, null);
    }

    @Test
    void test_count()
    {
        assertExpressionFail(ParseException.class, "COUNT asterisk doesn't support ALL/DISTINCT", "count(ALL *)");
        assertExpressionFail(ParseException.class, "COUNT asterisk doesn't support ALL/DISTINCT", "count(DISTINCT *)");
        // This is valid at parse stage but will throw later on when resolving function with it's arity
        assertExpression("x.map(y -> y).count(*)");
        assertExpression("count(*)", new UnresolvedFunctionCallExpression("sys", "count", null, asList(new AsteriskExpression(null)), null));
        assertExpression("count(1)", new UnresolvedFunctionCallExpression("sys", "count", null, asList(new LiteralIntegerExpression(1)), null));
    }

    @Test
    void test_count_asterisk_requires_group_by()
    {
        assertQueryFail(ParseException.class, "COUNT(*) requires a GROUP BY", "select count(*) from tbl");
        assertQueryFail(ParseException.class, "COUNT(*) requires a GROUP BY", "select col from tbl where count(*) > 1");
        // The sub query has its own scope
        assertQueryFail(ParseException.class, "COUNT(*) requires a GROUP BY", "select col, (select count(*) from tbl2 for object_array) x from tbl group by col");

        assertQuery("select count(*) from tbl group by 1");
        assertQuery("select col, count(*) from tbl group by col having count(*) > 1 order by count(*)");
        assertQuery("select col, (select count(*) from tbl2 group by 1 for object_array) x from tbl");
        // Scalar count of something else is fine
        assertQuery("select count(1) from tbl");
    }

    @Test
    void test_case()
    {
        assertExpression("case when a = 1 then 0 else 1 end");
    }

    @Test
    void test_backtick()
    {
        //@formatter:off
        assertExpression("'hello'+`world ${a+b}`", 
            add(
                litString("hello"),
                new se.kuseman.payloadbuilder.core.expression.TemplateStringExpression(
                    asList(
                        litString("world "),
                        add(ce("a"), ce("b"))))));
        //@formatter:on

        // // Test nested back tick
        //@formatter:off
        assertExpression("`hello ${a+` world ${b}`}`",
                new se.kuseman.payloadbuilder.core.expression.TemplateStringExpression(
                    asList(
                            litString("hello "),
                            add(
                                ce("a"),
                                new se.kuseman.payloadbuilder.core.expression.TemplateStringExpression(
                                    asList(litString(" world "), ce("b")))))));
        //@formatter:on

        assertExpression("`hello`", litString("hello"));
        assertExpression("`${'hello'}`", litString("hello"));
        assertExpression("`hello${' world'}`", litString("hello world"));

        assertExpression("`hello${null}`", litString("hello"));
    }

    @Test
    void test_backwards_compability_functions()
    {
        IExpression ce = new UnresolvedColumnExpression(QualifiedName.of("col"), -1, null);

        // cast
        IExpression expected = new CastExpression(ce, ResolvedType.of(Type.DateTime));

        assertExpression("cast(col, 'datetime')", expected);
        assertExpression("cast(col, datetime)", expected);
        assertExpression("cast(col as datetime)", expected);

        // attimezone
        expected = new AtTimeZoneExpression(ce, new se.kuseman.payloadbuilder.core.expression.LiteralStringExpression("Europe/Berlin"));

        assertExpression("attimezone(col, 'Europe/Berlin')", expected);
        assertExpression("col at time zone 'Europe/Berlin'", expected);

        // dateadd
        expected = new DateAddExpression(IDatePartExpression.Part.DAY, LiteralExpression.createLiteralNumericExpression("10"), ce);
        assertExpression("dateadd(day, 10, col)", expected);
        assertExpression("dateadd('day', 10, col)", expected);

        // datepart
        expected = new DatePartExpression(IDatePartExpression.Part.DAY, ce);
        assertExpression("datepart(day, col)", expected);
        assertExpression("datepart('day', col)", expected);

        // Assert that builtin expression functions cannot be dereferenced
        assertExpressionFail(ParseException.class, "DateAddExpression cannot be used as a dereference", "x.map(y -> y).dateadd(day, 10, col)");
    }

    @Test
    void test_set()
    {
        assertQuery("set @var = 10");
        assertQuery("set @@system_prop = false");
    }

    @Test
    void test_misc()
    {
        assertQuery("show tables");
        assertQuery("show functions");
        assertQuery("use cat");
        assertQuery("use cat.prop = 10");
        assertQueryFail(ParseException.class, "Cannot assign value to a catalog alias", "use cat = 10");
        assertQueryFail(ParseException.class, "Must provide an assignment value to a catalog property", "use cat.prop");

        assertQuery("if true then print 'hello' end if");
        assertQuery("if true then print 'hello' else print 'world' end if");

        assertQuery("drop table \"table\"");
        assertQuery("drop table cat#\"table\"");
        assertQuery("drop table if exists \"table\"");

        assertQuery("select top 10 1");
        assertQuery("select top (@a) 1");

        assertQuery("cache flush GENERIC/\"cache\".name");
    }

    @Test
    void test_not()
    {
        assertEquals(e("a + 2 = 10"), assertExpression("NOT NOT (a + 2 = 10)"));
        assertEquals(e("a"), assertExpression("NOT NOT a"));
        assertEquals(e("NOT a"), assertExpression("NOT NOT NOT a"));

        assertEquals(e("a = 10"), assertExpression("NOT NOT (a = 10)"));
        assertEquals(e("a != 10"), assertExpression("NOT NOT (a != 10)"));
        assertEquals(e("a > 10"), assertExpression("NOT NOT (a > 10)"));
        assertEquals(e("a >= 10"), assertExpression("NOT NOT (a >= 10)"));
        assertEquals(e("a < 10"), assertExpression("NOT NOT (a < 10)"));
        assertEquals(e("a <= 10"), assertExpression("NOT NOT (a <= 10)"));

        assertEquals(e("a NOT LIKE 'hello'"), assertExpression("NOT (a LIKE 'hello')"));
        assertEquals(e("a IS NULL"), assertExpression("NOT (a IS NOT NULL)"));

        assertEquals(e("null"), assertExpression("NOT (null)"));
        assertEquals(e("false"), assertExpression("NOT true"));
        assertEquals(e("true"), assertExpression("NOT false"));
    }

    @Test
    void test_cast()
    {
        assertExpression("cast(@var AS array)", new CastExpression(new VariableExpression("var"), ResolvedType.array(Type.Any)));
        assertExpression("cast(@var AS int)", new CastExpression(new VariableExpression("var"), ResolvedType.of(Type.Int)));
        assertExpression("cast(@var AS long)", new CastExpression(new VariableExpression("var"), ResolvedType.of(Type.Long)));
        assertExpression("cast(@var AS float)", new CastExpression(new VariableExpression("var"), ResolvedType.of(Type.Float)));
        assertExpression("cast(@var AS double)", new CastExpression(new VariableExpression("var"), ResolvedType.of(Type.Double)));
        assertExpression("cast(@var AS boolean)", new CastExpression(new VariableExpression("var"), ResolvedType.of(Type.Boolean)));

        // Test folding
        assertExpression("cast(null AS int)", new LiteralNullExpression(ResolvedType.of(Type.Int)));
        assertExpression("cast('123' AS int)", new LiteralIntegerExpression(123));
        assertExpression("cast('123' AS long)", new LiteralLongExpression(123L));
        assertExpression("cast('123.0' AS float)", new LiteralFloatExpression(123.0F));
        assertExpression("cast('123.0' AS double)", new LiteralDoubleExpression(123.0D));
        assertExpression("cast(123.0D AS decimal)", new LiteralDecimalExpression(Decimal.from(123.0D)));
        assertExpression("cast(123 AS boolean)", LiteralBooleanExpression.TRUE);
        assertExpression("cast(0 AS boolean)", LiteralBooleanExpression.FALSE);
        assertExpression("cast(123 AS string)", new LiteralStringExpression("123"));
        assertExpression("cast('2020-10-10' AS datetime)", new LiteralDateTimeExpression(EpochDateTime.from("2020-10-10")));
        assertExpression("cast('2020-10-10' AS datetimeoffset)", new LiteralDateTimeOffsetExpression(EpochDateTimeOffset.from("2020-10-10")));
        assertExpression("cast(123 AS string)", new LiteralStringExpression("123"));

        ValueVector expected = new LiteralArrayExpression(ValueVector.literalAny(1, 123)).getValue();
        ValueVector actual = ((LiteralArrayExpression) assertExpression("cast(123 AS array)", null)).getValue();
        VectorTestUtils.assertVectorsEquals(expected, actual);

    }

    @Test
    void test_selectItems_assignment()
    {
        assertSelect("select @var = 10");
        assertSelect("select @var = a.col from \"table\" a");
        assertSelectFail(ParseException.class, "Cannot combine variable assignment items with data retrieval items", "select @var = a.col, a.col2 from \"table\" a");
        assertSelectFail(ParseException.class, "Cannot combine variable assignment items with data retrieval items", "select @var = a.col, a.col2 from \"table\" a group by 'dummy'");

        assertSelectFail(ParseException.class, "Cannot assign to system variables", "select @@rowcount = 1");

        // Test assign a sub query
        assertSelect("select @var = (select 'value' key1, 1234 key2 for object)");
        assertSelect("select @var = (select Value from range(1,100) for array)");
    }

    @Test
    void test_subquery_expression()
    {
        //@formatter:off
        Statement expected =
                new LogicalSelectStatement(
                    new Projection(
                        new Filter(
                            new TableScan(
                                TableSchema.EMPTY,
                                new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "a"),
                                se.kuseman.payloadbuilder.api.catalog.DatasourceData.Projection.ALL,
                                emptyList(),
                                null),
                            null,
                            e("a.col > 10")),
                        asList(
                            e("a.col"),
                            new UnresolvedSubQueryExpression(
                                new OperatorFunctionScan(
                                    Schema.of(Column.of("output", Type.Any)),
                                    new Projection(
                                        new TableFunctionScan(
                                            new TableSourceReference(1, TableSourceReference.Type.FUNCTION, "", QualifiedName.of("open_table"), "a"),
                                            Schema.EMPTY,
                                            asList(e("a")),
                                            emptyList(),
                                            null),
                                        asList(new AsteriskExpression(QualifiedName.of("a"), null)),
                                        null),
                                    "",
                                    "objectarray",
                                    null),
                                null)),
                        null),
                    false);
        //@formatter:on
        Statement actual = s("select a.col, (select a.* from open_table(a) a for objectarray) from \"table\" a where a.col > 10");

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);

        assertSelectFail(ParseException.class, "Sub query expressions are only supported in projections", "select * from \"table\" where (select col1 > 10)");
        assertSelectFail(ParseException.class, "Sub queries without a FOR clause must return a single select item", "select *, (select co1, col2) from \"table\"");
        assertSelectFail(ParseException.class, "Sub queries without a FOR clause must return a single select item", "select *, (select co1, col2 from table2) from \"table\"");
        assertSelectFail(ParseException.class, "Sub queries without a FOR clause must return a single select item", "select *, (select * from table2) from \"table\"");

        assertSelect("select (select 1, 2 for array)");

        //@formatter:off
        assertSelect("" 
                + "select col, x.col2.key " 
                + "from " 
                + "( " 
                + "  select 'value' col, " 
                + "        (select 123 key for object) col2" 
                + ") x");
        //@formatter:on
    }

    @Test
    void test_selectItems()
    {
        assertSelect("select 'str' myObj from articleName an where an.lang_id = 1 order by an.id asc nulls last, an.id2 desc nulls first, an.id3, an.id4 desc, an.id4 nulls last");
        assertSelect("select an.art_id, an.a_flg = an.b_flg as \"boolean column\" from articleName an");
        assertSelect("select an.art_id \"my shiny field\", an.art_id \"my \"\"new id\", an.sku_id as \"my new ' id again\" from articleName an");
    }

    @Test
    void test_describe()
    {
        assertQuery("describe select * from \"table\"");
        assertQuery("analyze select * from \"table\"");

        // Analyze insert into
        assertQuery("analyze select * into #temp from \"table\"");
        assertQuery("describe select * into #temp from \"table\"");
    }

    @Test
    void test_functions()
    {
        assertExpression("isnull(null, 1+1.1)");
        assertExpression("coalesce(null, 1+1.1)");

        assertExpression("a.filter(x -> x.val > 0).map(x -> x.val).sum(x -> x.val2)");
        assertExpression("a.filter(x -> x.val > 0)");

        //@formatter:off
        UnresolvedFunctionCallExpression expected = new UnresolvedFunctionCallExpression(
                "",
                "map",
                null,
                asList(
                    new UnresolvedFunctionCallExpression(
                        "",
                        "flatMap",
                        null,
                        asList(
                            new UnresolvedColumnExpression(QualifiedName.of("aa"), -1, null),
                            new LambdaExpression(asList("x"),
                                    new UnresolvedColumnExpression(QualifiedName.of("x", "ap"), 0, null), new int[] { 0 })),
                        null),
                    new LambdaExpression(
                        asList("x"),
                        new CastExpression(
                            new UnresolvedColumnExpression(QualifiedName.of("x", "price_sales"), 0, null),
                            ResolvedType.of(Type.Float)),
                        new int[] { 0 })),
                null);
        //@formatter:on

        IExpression actual = e("aa.flatMap(x -> x.ap).map(x -> cast(x.price_sales, float))");

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);
    }

    @Test
    void test_dereference()
    {
        assertExpression("(a.b).c");

        assertExpression("a.b.c", new UnresolvedColumnExpression(QualifiedName.of("a", "b", "c"), -1, null));
        assertExpression("@list.filter(x -> x.value)", new UnresolvedFunctionCallExpression("", "filter", null,
                asList(new VariableExpression("list"), new LambdaExpression(asList("x"), new UnresolvedColumnExpression(QualifiedName.of("x", "value"), 0, null), new int[] { 0 })), null));
        assertExpression("a.hash()", new UnresolvedFunctionCallExpression("", "hash", null, asList(new UnresolvedColumnExpression(QualifiedName.of("a"), -1, null)), null));
        assertExpression("a.hash() + hash(a)",
                new ArithmeticBinaryExpression(IArithmeticBinaryExpression.Type.ADD,
                        new UnresolvedFunctionCallExpression("", "hash", null, asList(new UnresolvedColumnExpression(QualifiedName.of("a"), -1, null)), null),
                        new UnresolvedFunctionCallExpression("", "hash", null, asList(new UnresolvedColumnExpression(QualifiedName.of("a"), -1, null)), null)));
        assertExpression("a.b.c.hash().value", new se.kuseman.payloadbuilder.core.expression.DereferenceExpression(
                new UnresolvedFunctionCallExpression("", "hash", null, asList(new UnresolvedColumnExpression(QualifiedName.of("a", "b", "c"), -1, null)), null), "value"));
        assertExpression("a.b.c.hash().hash()", new UnresolvedFunctionCallExpression("", "hash", null,
                asList(new UnresolvedFunctionCallExpression("", "hash", null, asList(new UnresolvedColumnExpression(QualifiedName.of("a", "b", "c"), -1, null)), null)), null));
        assertExpression("a.b.c.hash().hash(123)",
                new UnresolvedFunctionCallExpression("", "hash", null,
                        asList(new UnresolvedFunctionCallExpression("", "hash", null, asList(new UnresolvedColumnExpression(QualifiedName.of("a", "b", "c"), -1, null)), null),
                                new LiteralIntegerExpression(123)),
                        null));
    }

    @Test
    void test_indirection()
    {
        // ==== Column ref

        // Subscript
        assertExpression("st[0]");
        assertExpression("st[0][1]");

        // Dereference
        assertExpression("st[0].id");
        assertExpression("st[0].id.id2");

        // Function call
        assertExpression("st.func()");
        assertExpression("st.func().func2()");

        // Mix
        assertExpression("st.func().b.a[0].func2()");

        // ==== Variable

        // Subscript
        assertExpression("@st[0]");
        assertExpression("@st[0][1]");

        // Dereference
        assertExpression("@st.id");
        assertExpression("@st.id.id2");

        // Function call
        assertExpression("@st.func()");
        assertExpression("@st.func().func2()");

        // Mix
        assertExpression("@st.func().b.a[0].func2()");

        // ==== Bracket

        // Subscript
        assertExpression("(a+b)[0]");
        assertExpression("(a+b)[0][1]");

        // Dereference
        assertExpression("(a+b).id");
        assertExpression("(a+b).id.id2");

        // Function call
        assertExpression("(a+b).func()");
        assertExpression("(a+b).func().func2()");

        // Mix
        assertExpression("(a+b).func().b.a[0].func2()");

        // ==== Function

        // Subscript
        assertExpression("func()[0]");
        assertExpression("func()[0][1]");

        // Dereference
        assertExpression("func().id");
        assertExpression("func().id.id2");

        // Function call
        assertExpression("func().func()");
        assertExpression("func().func().func2()");

        // Mix
        assertExpression("func().func().b.a[0].func2()");

        // Misc
        assertExpression("st[0].id");
        assertExpression("sys#regexp_match(message, 'SKU (.*) java.lang')[0]");
        assertExpression("st[0][1]");
        assertExpression("a.b.func().d.d[0].d");
        assertExpression("st.id[0]");
        assertExpression("x.pk[0].name[0]");
    }

    @Test
    void test_subquery()
    {
        assertSelectFail(ParseException.class, "Assignment selects are not allowed in sub query context", "select * from (select @a=1 from tableA) x");
        assertSelectFail(ParseException.class, "SELECT INTO are not allowed in sub query context", "select * from (select 1,2 into #temp from tableA) x");
        assertSelectFail(ParseException.class, "mismatched input '<EOF>'", "select * from (select 1 col1 ,2 col2 from tableA for object)");

        assertSelectFail(ParseException.class, "Columns alias(es) is not supported on sub query statements", "select * from (select 1 col1 ,2 col2 from tableA for object) x (a,b)");
        assertSelectFail(ParseException.class, "Columns alias(es) is not supported on expression selects", "select * from (@tbl) x (a,b)");

        // Verify that sub queries are allowed inside projections
        //@formatter:off
        assertQuery(""
                + "select ("
                + "  select col "
                + "  from tableA a"
                + "  cross apply ( "
                + "    select * "
                + "    from open_table(a.\"table\") "
                + "  ) x"
                + ") "
                + "from tableB ");
        //@formatter:on
    }

    @Test
    void test_control_flow()
    {
        assertQuery("if true then print 'hello' else print 'world' end if");
        assertQuery("print hash(a,b); print hash(10, null); print hash(123, 12.10);");
    }

    @Test
    void test_joins()
    {
        assertSelect("select art_id from article a");

        // Regular joins
        assertSelect("select a.art_id from article a inner join articleAttribute aa on aa.art_id = a.art_id");
        assertSelect("select a.art_id from article a left join articleAttribute aa on aa.art_id = a.art_id");
        assertSelect("select a.art_id from article a cross join articleAttribute aa ");

        // Apply joins
        assertSelect("select a.art_id from article a cross apply articleAttribute aa");
        assertSelect("select a.art_id from article a outer apply articleAttribute aa");
        assertSelect("select a.art_id from article a outer apply range(10) r");
        assertSelect("select a.art_id from article a outer apply range(@\"from\") r");

        // Populate joins
        assertSelect("select a.art_id from article a inner populate join articleAttribute aa on aa.art_id = a.art_id ");
        assertSelect("select a.art_id from article a left populate join articleAttribute aa on aa.art_id = a.art_id ");

        // Expression joins
        assertSelect("select * from tableA a inner join (a.tableCol) c ON c.languageCode = @languageCode");

        // Nested
        LogicalSelectStatement s = (LogicalSelectStatement) assertSelect(
                "select a.art_id from article a inner join (select * from articleAttribute aa  inner join articlePrice ap on ap.sku_id = aa.sku_id) aa with (populate=true) on aa.art_id = a.art_id ");

        // Verify backwards compatibility for populate
        assertEquals("aa", ((Join) s.getSelect()
                .getChildren()
                .get(0)).getPopulateAlias());

        // CSOFF
        assertSelect(
                "select a.art_id from article a inner join (select * from articleAttribute aa  left join articlePrice ap with (populate=true) on ap.sku_id = aa.sku_id) aa with (populate=true) on aa.art_id = a.art_id ");
        // CSON

        assertQueryFail(ParseException.class, "Alias is mandatory on table sources when having joins", "select * from \"table\" inner join tableA a on a.col = col");
        assertQueryFail(ParseException.class, "Alias is mandatory on joined table sources", "select * from \"table\" t inner join tableA on col = t.col");

        // TODO: more parser tests, where, orderby, group by
    }

    @Test
    void test_insert_into()
    {
        assertQuery("""
                DESCRIBE
                INSERT INTO sys#table1(col1, col2)
                values (1, 2)
                ,      (3, 4)
                """);

        assertQuery("""
                ANALYZE
                INSERT INTO sys#table1(col1, col2)
                values (1, 2)
                ,      (3, 4)
                """);

        assertQuery("""
                INSERT INTO sys#table1(col1, col2)
                values (1, 2)
                ,      (3, 4)
                """);

        assertQuery("""
                INSERT INTO sys#table1(col1, col2)
                select 1,2
                """);

        assertQuery("""
                INSERT TOP 10 INTO es#table1(col1, col2)
                select 1,2
                """);

        assertQuery("""
                INSERT TOP 10 INTO table1(col1, col2)
                select *
                FROM
                (
                    VALUES (1,2)
                    ,      (3,4)
                ) t (col3, col3)
                """);

        assertQuery("""
                INSERT TOP 10 INTO table1(col1, col2) WITH (transactionType='BATCH')
                select *
                FROM
                (
                    VALUES (1,2)
                    ,      (3,4)
                ) t (col3, col3)
                """);

        assertQueryFail(ParseException.class, "Insert statements cannot have assignments", """
                INSERT TOP 10 INTO es#table1(col1, col2)
                select @value = col2
                from jdbc#table2
                where col2 > 10
                """);

        // Verify that nested limits are collapsed
        Limit plan = (Limit) ((LogicalInsertIntoStatement) assertQuery("""
                INSERT TOP 1 INTO table1(col1, col2)
                select TOP 2 col3, col4
                FROM
                (
                VALUES (1,2)
                , (3,4)
                ) t (col3, col4)
                """).getStatements()
                .get(0)).getInput()
                .getSelect();

        assertFalse(plan.getInput() instanceof Limit, "Nested limits should have been collapsed");
        assertEquals(LiteralIntegerExpression.createLiteralNumericExpression("1"), plan.getLimitExpression());

        // Verify that we take the smallest TOP
        plan = (Limit) ((LogicalInsertIntoStatement) assertQuery("""
                INSERT TOP 2 INTO table1(col1, col2)
                select TOP 1 col3, col4
                FROM
                (
                VALUES (1,2)
                , (3,4)
                ) t (col3, col4)
                """).getStatements()
                .get(0)).getInput()
                .getSelect();

        assertFalse(plan.getInput() instanceof Limit, "Nested limits should have been collapsed");
        assertEquals(LiteralIntegerExpression.createLiteralNumericExpression("1"), plan.getLimitExpression());
    }

    @Test
    void test_select()
    {
        // Selects without table source
        assertEquals(new LogicalSelectStatement(ConstantScan.create(asList(litInt(1)), null), false), assertSelect("select 1"));
        assertSelect("select 1 where false");
        assertSelect("select 1 order by 1");
        assertSelect("select top 10 1");

        //@formatter:off
        assertEquals(new LogicalSelectStatement(
                new Projection(
                    new ExpressionScan(
                        new TableSourceReference(0, TableSourceReference.Type.EXPRESSION, "", QualifiedName.of("a.b"), "a"),
                        Schema.EMPTY,
                        e("a.b"),
                        null),
                    List.of(new AsteriskExpression(null)),
                    null),
                false), assertSelect("select * from (a.b) a"));
        //@formatter:on

        assertSelectFail(ParseException.class, "Expression scans cannot have options", "select * from (a.b) a with (a=123)");

        assertSelectFail(ParseException.class, "Variable scans cannot be a system variable", "select * from @@tbl");

        assertQuery("select ( select 'value' key for object) select ( select 'value2' key for object)");

        assertSelectFail(ParseException.class, "Cannot have a GROUP BY clause without a FROM", "select 1 group by 1");

        assertSelectFail(ParseException.class, "Must specify table source", "select *");
        assertSelectFail(ParseException.class, "Must specify table source", "select (select *)");
        assertSelectFail(ParseException.class, "Must specify table source", "select (select * for object)");
    }

    @Test
    void test_table_value_ctor()
    {
        assertSelectFail(ParseException.class, "Count of each row must equal the column count.", """
                select *
                from
                (
                    values (1,2,3), (4,5,6)
                ) x
                """);

        assertSelectFail(ParseException.class, "All rows expressions must be of equal size", """
                select *
                from
                (
                    values (1,2,3), (4,6)
                ) x (a,b,c)
                """);

        assertSelect("""
                select *
                from
                (
                    values (1,2,3), (4,5,6)
                ) x (a,b,c)
                """);

        // assertEquals(ConstantScan.ONE_ROW_EMPTY_SCHEMA, ConstantScan.create("", List.of(), List.of(List.of()), null));
        // assertEquals(ConstantScan.ZERO_ROWS_EMPTY_SCHEMA, ConstantScan.create("", List.of(), List.of(), null));
    }

    @Test
    void test_logical_booleans()
    {
        assertExpression("a and (b or c)");
        assertExpression("a and b and c and d");
        assertExpression("a or b or c or d");
        assertExpression("a or b and c or d and e");
    }

    @Test
    void test_like()
    {
        //@formatter:off
        assertExpression("col like 'hello' and col2 not like 'world'",
                new se.kuseman.payloadbuilder.core.expression.LogicalBinaryExpression(se.kuseman.payloadbuilder.api.expression.ILogicalBinaryExpression.Type.AND,
                        new se.kuseman.payloadbuilder.core.expression.LikeExpression(
                                new UnresolvedColumnExpression(QualifiedName.of("col"), -1, null),
                                new se.kuseman.payloadbuilder.core.expression.LiteralStringExpression("hello"), false, null),
                        new se.kuseman.payloadbuilder.core.expression.LikeExpression(
                                new UnresolvedColumnExpression(QualifiedName.of("col2"), -1, null),
                                new se.kuseman.payloadbuilder.core.expression.LiteralStringExpression("world"), true, null)));
        //@formatter:on
    }

    @Test
    void test_expressions()
    {
        assertExpression("1");
        assertExpression("+1");
        assertExpression("-1");
        assertExpression("1+1");
        assertExpression("1-1");
        assertExpression("1/1");
        assertExpression("1*1");
        assertExpression("1%1");
        assertExpression("a and b");
        assertExpression("a or b");
        assertExpression("a > 1");
        assertExpression("a >= 1");
        assertExpression("a < 1");
        assertExpression("a <= 1");
        assertExpression("a = 1");
        assertExpression("a != 1");
        assertExpression("not a != 1");
        assertExpression("not a in (1,1,true,2,3.,3,null,false)");
        assertExpression("@value > 10 AND @value_two < 20");
        assertExpression("a IN (1,2,3)");
        assertExpression("a NOT IN (1,2,3)");
        assertExpression("@a");
        assertExpression("@@rowcount");

        // Test PEMDAS operator order
        // (P)arenthesis
        // (E)xponents
        // (M)ultiplication and (D)ivision
        // (A)ddition and (S)ubtraction
        // Left to right
        // 6/2*(1+2)
        // 6/2*3
        // 3*3 = 9
        assertExpression("6/2*(1+2)", new LiteralIntegerExpression(9));
    }

    @Test
    void test_lambda_and_scopes()
    {
        assertExpression("articleAttribute.filter(a -> a.sku_id > 0)");
        assertExpression("articleAttribute.filter(a -> a.sku_id > 0).map(aa -> aa.sku_id).sum()");
        assertExpression("articleAttribute.filter(a -> a.sku_id > 0).price.map(p -> p.price_sales).sum()");

        assertExpression("articleAttribute.map(aa -> aa.price.map(ap -> ap.campaigns.map(c -> c.camp_name)))");

        assertExpression("articleAttribute.map(aa -> aa.price.map(ap -> ap.campaigns.map(c -> c.camp_name)))");

        // Reuse lambda parameter in sibling scope
        assertExpression("articleAttribute.map(aa -> aa.price.map(a -> a.price_sales) and aa.balance.map(a -> a.balance_disp))");

        // Lambda parameter already in use
        assertExpressionFail(ParseException.class, "Lambda identifier a is already defined in scope", "articleAttribute.map(a -> a.price.map(a -> a.price_sales))");
    }

    protected void assertSelectFail(Class<? extends Exception> expected, String messageContains, String query)
    {
        try
        {
            s(query);
            fail("Query should fail with " + expected + " containing message: " + messageContains);
        }
        catch (Exception e)
        {
            if (!expected.isAssignableFrom(e.getClass()))
            {
                throw e;
            }
            assertTrue(isNotBlank(messageContains)
                    && e.getMessage()
                            .contains(messageContains),
                    e.getMessage());
        }
    }

    protected void assertQueryFail(Class<? extends Exception> expected, String messageContains, String query)
    {
        try
        {
            assertQuery(query);
            fail("Query should fail with " + expected + " containing message: " + messageContains);
        }
        catch (Exception e)
        {
            if (!expected.isAssignableFrom(e.getClass()))
            {
                throw e;
            }
            assertTrue(isNotBlank(messageContains)
                    && e.getMessage()
                            .contains(messageContains),
                    e.getMessage());
        }
    }

    private IExpression assertExpression(String expression)
    {
        return assertExpression(expression, null);
    }

    private IExpression assertExpression(String expression, IExpression expected)
    {
        IExpression e = e(expression);
        if (expected != null)
        {
            assertEquals(expected, e);
        }
        return e;
    }

    private Statement assertSelect(String select)
    {
        return s(select);
    }

    private QueryStatement assertQuery(String query)
    {
        return PARSER.parseQuery(query, null);
    }

    private void assertExpressionFail(Class<? extends Exception> expected, String messageContains, String expression)
    {
        try
        {
            e(expression);
            fail();
        }
        catch (Exception e)
        {
            if (!expected.isAssignableFrom(e.getClass()))
            {
                throw e;
            }

            assertTrue(e.getMessage()
                    .contains(messageContains), e.getMessage());
        }
    }

    private IExpression e(String expression)
    {
        return PARSER.parseExpression(expression);
    }

    private se.kuseman.payloadbuilder.core.statement.Statement s(String expression)
    {
        return PARSER.parseSelect(expression);
    }
}
