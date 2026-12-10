package se.kuseman.payloadbuilder.core.planning;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.emptySet;
import static org.apache.commons.lang3.ObjectUtils.getIfNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static se.kuseman.payloadbuilder.api.utils.MapUtils.entry;
import static se.kuseman.payloadbuilder.api.utils.MapUtils.ofEntries;
import static se.kuseman.payloadbuilder.core.utils.CollectionUtils.asSet;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.commons.lang3.tuple.Triple;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import se.kuseman.payloadbuilder.api.QualifiedName;
import se.kuseman.payloadbuilder.api.catalog.Catalog;
import se.kuseman.payloadbuilder.api.catalog.Column.Type;
import se.kuseman.payloadbuilder.api.catalog.CompileException;
import se.kuseman.payloadbuilder.api.catalog.DatasourceData;
import se.kuseman.payloadbuilder.api.catalog.FunctionInfo;
import se.kuseman.payloadbuilder.api.catalog.IDatasink;
import se.kuseman.payloadbuilder.api.catalog.IDatasource;
import se.kuseman.payloadbuilder.api.catalog.IPredicate;
import se.kuseman.payloadbuilder.api.catalog.ISortItem.NullOrder;
import se.kuseman.payloadbuilder.api.catalog.ISortItem.Order;
import se.kuseman.payloadbuilder.api.catalog.Index;
import se.kuseman.payloadbuilder.api.catalog.Index.ColumnsType;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.OptionInfo;
import se.kuseman.payloadbuilder.api.catalog.ResolvedType;
import se.kuseman.payloadbuilder.api.catalog.ScalarFunctionInfo;
import se.kuseman.payloadbuilder.api.catalog.Schema;
import se.kuseman.payloadbuilder.api.catalog.TableSchema;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.IQuerySession;
import se.kuseman.payloadbuilder.api.execution.ISeekPredicate;
import se.kuseman.payloadbuilder.api.execution.TupleIterator;
import se.kuseman.payloadbuilder.api.execution.TupleVector;
import se.kuseman.payloadbuilder.api.execution.ValueVector;
import se.kuseman.payloadbuilder.api.expression.IComparisonExpression;
import se.kuseman.payloadbuilder.api.expression.IExpression;
import se.kuseman.payloadbuilder.core.catalog.CoreColumn;
import se.kuseman.payloadbuilder.core.catalog.TableSourceReference;
import se.kuseman.payloadbuilder.core.catalog.system.SystemCatalog;
import se.kuseman.payloadbuilder.core.common.SchemaUtils;
import se.kuseman.payloadbuilder.core.execution.QuerySession;
import se.kuseman.payloadbuilder.core.expression.AggregateWrapperExpression;
import se.kuseman.payloadbuilder.core.expression.AliasExpression;
import se.kuseman.payloadbuilder.core.expression.AsteriskExpression;
import se.kuseman.payloadbuilder.core.expression.ComparisonExpression;
import se.kuseman.payloadbuilder.core.expression.FunctionCallExpression;
import se.kuseman.payloadbuilder.core.expression.InExpression;
import se.kuseman.payloadbuilder.core.expression.LikeExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralArrayExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralBooleanExpression;
import se.kuseman.payloadbuilder.core.expression.LiteralStringExpression;
import se.kuseman.payloadbuilder.core.expression.NullPredicateExpression;
import se.kuseman.payloadbuilder.core.expression.VariableExpression;
import se.kuseman.payloadbuilder.core.parser.Location;
import se.kuseman.payloadbuilder.core.physicalplan.APhysicalPlanTest;
import se.kuseman.payloadbuilder.core.physicalplan.AnalyzeInterceptor;
import se.kuseman.payloadbuilder.core.physicalplan.Assert;
import se.kuseman.payloadbuilder.core.physicalplan.ConstantScan;
import se.kuseman.payloadbuilder.core.physicalplan.DescribePlan;
import se.kuseman.payloadbuilder.core.physicalplan.ExpressionPredicate;
import se.kuseman.payloadbuilder.core.physicalplan.ExpressionScan;
import se.kuseman.payloadbuilder.core.physicalplan.Filter;
import se.kuseman.payloadbuilder.core.physicalplan.HashAggregate;
import se.kuseman.payloadbuilder.core.physicalplan.HashMatch;
import se.kuseman.payloadbuilder.core.physicalplan.IPhysicalPlan;
import se.kuseman.payloadbuilder.core.physicalplan.IndexSeek;
import se.kuseman.payloadbuilder.core.physicalplan.InsertInto;
import se.kuseman.payloadbuilder.core.physicalplan.Limit;
import se.kuseman.payloadbuilder.core.physicalplan.NestedLoop;
import se.kuseman.payloadbuilder.core.physicalplan.OperatorFunctionScan;
import se.kuseman.payloadbuilder.core.physicalplan.Projection;
import se.kuseman.payloadbuilder.core.physicalplan.Sort;
import se.kuseman.payloadbuilder.core.physicalplan.TableFunctionScan;
import se.kuseman.payloadbuilder.core.physicalplan.TableScan;
import se.kuseman.payloadbuilder.core.statement.PhysicalStatement;
import se.kuseman.payloadbuilder.core.statement.QueryStatement;
import se.kuseman.payloadbuilder.core.utils.CollectionUtils;
import se.kuseman.payloadbuilder.test.VectorTestUtils;

/** Test of {@link QueryPlanner} */
class QueryPlannerTest extends APhysicalPlanTest
{
    @BeforeEach
    void setup()
    {
        session.setDefaultCatalogAlias("t");
    }

    /** Regression test for a nested loop that got cached when it shouldn't have. */
    @Test
    void test_cache_inner_plan_regression()
    {
        //@formatter:off
        String query = """
               select
               (
                   SELECT
                   (
                       select *
                       from (v.campaign) x
                       FOR OBJECT_ARRAY
                   ) camps
                   FOR OBJECT
                ) price
                from variant v
               """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference variant = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("variant"), "v");
        TableSourceReference v_campaign = new TableSourceReference(1, TableSourceReference.Type.EXPRESSION, "", QualifiedName.of("v.campaign"), "x");

        //@formatter:off
        Schema variantSchema = Schema.of(ast("v", variant));
        Schema campsSchema = Schema.of(
                ast("x", v_campaign)
                );
        Schema priceSchema = Schema.of(
                col("camps", ResolvedType.table(campsSchema))
                );
        IPhysicalPlan expected = new Projection(
                8,
                NestedLoop.leftJoin(
                    7,
                    new TableScan(
                        0,
                        variantSchema,
                        variant,
                        "test",
                        t.scanDataSources.get(0),
                        emptyList()),
                    new OperatorFunctionScan(
                        6,
                        new Projection(
                            5,
                            NestedLoop.leftJoin(
                                4,
                                new ConstantScan(1, TupleVector.CONSTANT),
                                new OperatorFunctionScan(
                                    3,
                                    new ExpressionScan(
                                        2,
                                        v_campaign,
                                        campsSchema,
                                        ocre("campaign", variant, CoreColumn.Type.NAMED_ASTERISK)),
                                    SystemCatalog.get().getOperatorFunction("object_array"),
                                    "sys",
                                    Schema.of(col("__expr1", ResolvedType.table(campsSchema), true))),
                                Set.of(nast("campaign", ResolvedType.ANY, variant)),
                                null,
                                Schema.of(ast("v", ResolvedType.ANY, variant))),
                            Schema.of(col("camps", ResolvedType.table(campsSchema))),
                            List.of(new AliasExpression(ce("__expr1", 0, ResolvedType.table(campsSchema)), "camps")),
                            null),
                        SystemCatalog.get().getOperatorFunction("object"),
                        "sys",
                        Schema.of(col("__expr0", ResolvedType.object(priceSchema), true))),
                    Set.of(nast("campaign", ResolvedType.ANY, variant)),
                    null,
                    Schema.of(ast("v", variant))),
                Schema.of(col("price", ResolvedType.object(priceSchema))),
                List.of(new AliasExpression(ce("__expr0", ResolvedType.object(priceSchema)), "price")),
                null);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_cache_inner_plan_with_nested_complex_structure()
    {
        //@formatter:off
        String query = """
               select
               (
                   SELECT
                   (
                       select *
                       from (values(1,2,3)) x(col1,col2,col3)
                       FOR OBJECT_ARRAY
                   ) camps
                   FOR OBJECT
                ) price
                from variant v
               """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference variant = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("variant"), "v");
        TableSourceReference x = new TableSourceReference(1, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("x"), "x");

        //@formatter:off
        Schema variantSchema = Schema.of(ast("v", variant));
        Schema constantSchema = Schema.of(
                col("col1", Type.Int, x),
                col("col2", Type.Int, x),
                col("col3", Type.Int, x));
        Schema priceSchema = Schema.of(
                col("camps", ResolvedType.table(constantSchema))
                );
        IPhysicalPlan expected = new Projection(
                8,
                NestedLoop.leftJoin(
                    7,
                    new TableScan(
                        0,
                        variantSchema,
                        variant,
                        "test",
                        t.scanDataSources.get(0),
                        emptyList()),
                    new OperatorFunctionScan(
                        6,
                        new Projection(
                            5,
                            NestedLoop.leftJoin(
                                4,
                                new ConstantScan(1, TupleVector.CONSTANT),
                                new OperatorFunctionScan(
                                    3,
                                    new ConstantScan(2, TupleVector.of(constantSchema)),
                                    SystemCatalog.get().getOperatorFunction("object_array"),
                                    "sys",
                                    Schema.of(col("__expr1", ResolvedType.table(constantSchema), true))),
                                null,
                                false),
                            Schema.of(col("camps", ResolvedType.table(constantSchema))),
                            List.of(new AliasExpression(ce("__expr1", 0, ResolvedType.table(constantSchema)), "camps")),
                            null),
                        SystemCatalog.get().getOperatorFunction("object"),
                        "sys",
                        Schema.of(col("__expr0", ResolvedType.object(priceSchema), true))),
                    null,
                    false),
                Schema.of(col("price", ResolvedType.object(priceSchema))),
                List.of(new AliasExpression(ce("__expr0", ResolvedType.object(priceSchema)), "price")),
                null);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_sub_query_filter_elimination()
    {
        // Verify that the nested filters are merged when the subquery are eliminated
        //@formatter:off
        String query = """
               select *
               from
               (
                 select *
                 from tableA a
                 where a.col1 > 10
               ) x
               where x.col > 20
               """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));

        //@formatter:off
        IPhysicalPlan expected = new Filter(
                1,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new ExpressionPredicate(and(gt(cre("col1", tableA, CoreColumn.Type.NAMED_ASTERISK), intLit(10)), gt(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK), intLit(20))))
                );
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_sub_query_filter_elimination_analyze()
    {
        // Verify that the nested filters are merged when the subquery are eliminated
        //@formatter:off
        String query = """
               analyze
               select *
               from
               (
                 select *
                 from tableA a
                 where a.col1 > 10
               ) x
               where x.col > 20
               """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));

        //@formatter:off
        IPhysicalPlan expected = new DescribePlan(4,
                    new AnalyzeInterceptor(
                        3,
                        new Filter(
                            2,
                            new AnalyzeInterceptor(
                                1,
                                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList())
                            ),
                            new ExpressionPredicate(and(gt(cre("col1", tableA, CoreColumn.Type.NAMED_ASTERISK), intLit(10)),
                                    gt(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK), intLit(20))))
                        )),
                    true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_nested_sub_query_projection_elimination()
    {
        // Verify that the nested projections are merged when the subquery are eliminated
        //@formatter:off
        String query = """
                select z.col1, col2
                from
                (
                  select *
                  from
                  (
                      select *
                      from
                      (
                        select *
                        from tableA
                      ) x
                  ) y
                ) z
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(3, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");

        Schema expectedSchemaA = Schema.of(ast("", tableA));

        //@formatter:off
        IPhysicalPlan expected = new Projection(
                1,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                Schema.of(
                    nast("col1", ResolvedType.ANY, tableA),
                    nast("col2", ResolvedType.ANY, tableA)
                ),
                List.of(cre("col1", tableA, CoreColumn.Type.NAMED_ASTERISK), cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                null
                );
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_sub_query_projection_elimination()
    {
        // Verify that the nested projections are merged when the subquery are eliminated
        //@formatter:off
        String query = """
                select x.col1, x.col2, x.col3 + x.col2
                from
                (
                  select col1, col2, col3
                  from tableA
                ) x
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference subQueryX = new TableSourceReference(0, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("x"), "x");
        Schema expectedSchemaA = Schema.of(ast("", tableA));

        //@formatter:off
        IPhysicalPlan expected = new Projection(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                Schema.of(
                    nast("col1", ResolvedType.ANY, tableA),
                    nast("col2", ResolvedType.ANY, tableA),
                    col("", Type.Any, "col3 + col2")
                ),
                List.of(cre("col1", tableA, CoreColumn.Type.NAMED_ASTERISK),
                        cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK),
                        add(cre("col3", tableA, CoreColumn.Type.NAMED_ASTERISK), cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK))),
                subQueryX
                );
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_sub_query_projection_elimination_analyze()
    {
        // Verify that the nested projections are merged when the subquery are eliminated
        //@formatter:off
        String query = """
                analyze
                select x.col1, x.col2, x.col3 + x.col2
                from
                (
                  select col1, col2, col3
                  from tableA
                ) x
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference subQueryX = new TableSourceReference(0, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("x"), "x");
        Schema expectedSchemaA = Schema.of(ast("", tableA));

        //@formatter:off
        IPhysicalPlan expected =
                new DescribePlan(
                    6,
                    new AnalyzeInterceptor(
                        5,
                        new Projection(
                            4,
                            new AnalyzeInterceptor(
                                1,
                                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList())
                            ),
                            Schema.of(
                              nast("col1", ResolvedType.ANY, tableA),
                              nast("col2", ResolvedType.ANY, tableA),
                              col("", Type.Any, "col3 + col2")
                            ),
                            List.of(cre("col1", tableA, CoreColumn.Type.NAMED_ASTERISK), cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK),
                                    add(cre("col3", tableA, CoreColumn.Type.NAMED_ASTERISK), cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK))),
                            subQueryX
                        )
                    ),
                    true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_sub_query_projection_elimination_2()
    {
        // Verify ordinals when eliminating projections/subqueries
        // The x.col before sub query elimination contains
        // an ordinal resolved expression which is later on removed when merging projections
        //@formatter:off
        String query = """
                select x.col
                from
                (
                  select a.col1 + a.col2 col, a.col3
                  from tableA a
                ) x
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference subQueryX = new TableSourceReference(0, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("x"), "x");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));

        //@formatter:off
        IPhysicalPlan expected = new Projection(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                Schema.of(
                    col("col", Type.Any, subQueryX)
                ),
                List.of(new AliasExpression(add(cre("col1", tableA, CoreColumn.Type.NAMED_ASTERISK), cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK)), "col")),
                subQueryX
                );
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_using_same_table_ref_different_places()
    {
        // t.value and f.value both refers range(1,0) without alias
        // make sure analyzer still can see a equi
        // test of a regression where TableSourceReference wasn't unique regarding placement in tree
        //@formatter:off
        String query = """
                select *
                from (
                  select *
                  from tableA
                ) f
                inner join
                (
                  select *
                  from tableA
                ) t
                 on t.value = f.value
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference tableA1 = new TableSourceReference(3, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        Schema expectedSchemaA = Schema.of(ast("", tableA));
        Schema expectedSchemaA1 = Schema.of(ast("", tableA1));

        //@formatter:off
        IPhysicalPlan expected = new HashMatch(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new TableScan(1, expectedSchemaA1, tableA1, "test", t.scanDataSources.get(1), emptyList()),
                List.of(cre("value", tableA, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("value", tableA1, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(eq(cre("value", tableA1, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK),
                        cre("value", tableA, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK))),
                null,
                false,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_using_same_table_ref_different_places_2()
    {
        //@formatter:off
        String query = """
                select *
                from (
                  select *
                  from tableA
                ) f
                inner join
                (
                  select col1 + col2 value
                  from tableA
                ) t
                 on t.value = f.value
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference tableA1 = new TableSourceReference(3, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference subQueryT = new TableSourceReference(2, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("t"), "t");

        Schema expectedSchemaA = Schema.of(ast("", tableA));
        Schema expectedSchemaA1 = Schema.of(ast("", tableA1));

        //@formatter:off
        IPhysicalPlan expected = new HashMatch(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Projection(
                  2,
                  new TableScan(1, expectedSchemaA1, tableA1, "test", t.scanDataSources.get(1), emptyList()),
                  Schema.of(
                      col("value", Type.Any, subQueryT)
                  ),
                  List.of(new AliasExpression(add(cre("col1", tableA1, CoreColumn.Type.NAMED_ASTERISK),
                          cre("col2", tableA1, CoreColumn.Type.NAMED_ASTERISK)), "value")),
                  subQueryT),
                List.of(cre("value", tableA, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("value", subQueryT, ResolvedType.of(Type.Any), CoreColumn.Type.REGULAR)),
                new ExpressionPredicate(eq(cre("value", subQueryT, ResolvedType.of(Type.Any), CoreColumn.Type.REGULAR),
                        cre("value", tableA, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK))),
                null,
                false,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_using_same_table_ref_different_places_3()
    {
        //@formatter:off
        String query = """
                select *
                from (
                  select col3 + col4 value
                  from tableA
                ) f
                inner join
                (
                  select col1 + col2 value
                  from tableA
                ) t
                 on t.value = f.value
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference tableA1 = new TableSourceReference(3, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference subQueryT = new TableSourceReference(2, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("t"), "t");
        TableSourceReference subQueryF = new TableSourceReference(0, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("f"), "f");

        Schema expectedSchemaA = Schema.of(ast("", tableA));
        Schema expectedSchemaA1 = Schema.of(ast("", tableA1));

        //@formatter:off
        IPhysicalPlan expected = new HashMatch(
                4,
                new Projection(
                    1,
                    new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                    Schema.of(
                        col("value", Type.Any, subQueryF)
                    ),
                    List.of(new AliasExpression(add(cre("col3", tableA, CoreColumn.Type.NAMED_ASTERISK),
                            cre("col4", tableA, CoreColumn.Type.NAMED_ASTERISK)), "value")),
                    subQueryF),
                new Projection(
                    3,
                    new TableScan(2, expectedSchemaA1, tableA1, "test", t.scanDataSources.get(1), emptyList()),
                    Schema.of(
                        col("value", Type.Any, subQueryT)
                    ),
                    List.of(new AliasExpression(add(cre("col1", tableA1, CoreColumn.Type.NAMED_ASTERISK),
                            cre("col2", tableA1, CoreColumn.Type.NAMED_ASTERISK)), "value")),
                    subQueryT),
                List.of(cre("value", subQueryF, 0)),
                List.of(cre("value", subQueryT, 1)),
                new ExpressionPredicate(eq(cre("value", subQueryT, 1), cre("value", subQueryF, 0))),
                null,
                false,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_using_same_table_ref_different_places_non_equi()
    {
        //@formatter:off
        String query = """
                select *
                from (
                  select *
                  from tableA
                ) f
                inner join
                (
                  select *
                  from tableA
                ) t
                 on t.value > f.value
                """;
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");
        TableSourceReference tableA1 = new TableSourceReference(3, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "");

        Schema expectedSchemaA = Schema.of(ast("", tableA));
        Schema expectedSchemaA1 = Schema.of(ast("", tableA1));

        //@formatter:off
        IPhysicalPlan expected = NestedLoop.innerJoin(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new TableScan(1, expectedSchemaA1, tableA1, "test", t.scanDataSources.get(1), emptyList()),
                new ExpressionPredicate(gt(cre("value", tableA1, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK),
                        cre("value", tableA, ResolvedType.of(Type.Any), CoreColumn.Type.NAMED_ASTERISK))),
                null,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_outer_apply_non_correlated()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "outer apply ("
                + "  select * "
                + "  from tableB b "
                + ") b ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(2, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        //@formatter:off
        IPhysicalPlan expected = NestedLoop.leftJoin(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                null,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_outer_apply_correlated()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "outer apply ("
                + "  select * "
                + "  from tableB b "
                + "  where id = a.id "
                + ") b ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(2, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        //@formatter:off
        IPhysicalPlan expected = NestedLoop.leftJoin(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                    new ExpressionPredicate(eq(cre("id", tableB, CoreColumn.Type.NAMED_ASTERISK), ocre("id", tableA, CoreColumn.Type.NAMED_ASTERISK)))),
                asSet(nast("id", ResolvedType.of(Type.Any), tableA)),
                null,
                expectedSchemaA);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_cross_apply_correlated()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "cross apply ("
                + "  select * "
                + "  from tableB b "
                + "  where id = a.id "
                + ") b ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(2, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        //@formatter:off
        IPhysicalPlan expected = NestedLoop.innerJoin(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                    new ExpressionPredicate(eq(cre("id", tableB, CoreColumn.Type.NAMED_ASTERISK), ocre("id", tableA, CoreColumn.Type.NAMED_ASTERISK)))),
                asSet(nast("id", ResolvedType.of(Type.Any), tableA)),
                null,
                expectedSchemaA);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_cross_join()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "cross join tableB b "
                + "where b.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        IPhysicalPlan expected = NestedLoop.innerJoin(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                    new ExpressionPredicate(eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))),
                null,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_cross_join_force_no_cache_option()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "cross join tableB b "
                + "where b.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        session.setSystemProperty(QuerySession.FORCE_NO_INNER_CACHE, ValueVector.literalBoolean(true, 1));

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        
        IPhysicalPlan expected = NestedLoop.innerJoin(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                    new ExpressionPredicate(eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))),
                null,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_top()
    {
        //@formatter:off
        String query = ""
                + "select top 100 * "
                + "from tableA a ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));

        //@formatter:off
        IPhysicalPlan expected = new Limit(
                1,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                intLit(100));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
        assertEquals(List.of(100), t.topCounts);
    }

    /**
     * Regression test: TOP must not be pushed down when a GROUP BY sits between the Limit and the table scan, otherwise the SQL-level limit would cut rows before aggregation instead of after it.
     */
    @Test
    void test_top_not_pushed_down_with_group_by()
    {
        //@formatter:off
        String query = ""
                + "select top 100 a.col, count(1) "
                + "from tableA a "
                + "group by a.col ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        StatementPlanner.plan(session, queryStatement);

        assertEquals(List.of(-1), t.topCounts);
    }

    /** Regression test: TOP must not be pushed down when the catalog may not fully consume the WHERE predicate, otherwise a leftover in-memory filter would run on an already-limited row set. */
    @Test
    void test_top_not_pushed_down_with_where()
    {
        //@formatter:off
        String query = ""
                + "select top 100 * "
                + "from tableA a "
                + "where a.col = 1 ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        StatementPlanner.plan(session, queryStatement);

        assertEquals(List.of(-1), t.topCounts);
    }

    /** Regression test: TOP must not be pushed down when the catalog may not fully consume the ORDER BY, otherwise the limited rows would be sorted rather than the sort applied before limiting. */
    @Test
    void test_top_not_pushed_down_with_order_by()
    {
        //@formatter:off
        String query = ""
                + "select top 100 * "
                + "from tableA a "
                + "order by a.col ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        StatementPlanner.plan(session, queryStatement);

        assertEquals(List.of(-1), t.topCounts);
    }

    /** Regression test: TOP must not be pushed down to either side of a join since the join can change how many rows from a single table source end up in the result. */
    @Test
    void test_top_not_pushed_down_with_join()
    {
        //@formatter:off
        String query = ""
                + "select top 100 * "
                + "from tableA a "
                + "inner join tableB b "
                + "  on b.id = a.id ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        StatementPlanner.plan(session, queryStatement);

        assertEquals(List.of(-1, -1), t.topCounts);
    }

    @Test
    void test_temp_table()
    {
        //@formatter:off
        String query = "select 1 col1 into #tableA "
                + "select * "
                + "from #tableA a ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        //@formatter:off
        IPhysicalPlan expected = new InsertInto(1, new ConstantScan(0, TupleVector.of(
                Schema.of(col("col1", ResolvedType.INT)), List.of(ValueVector.literalInt(1, 1)))), null, new IDatasink()
        {
            @Override
            public void execute(IExecutionContext context, Supplier<TupleIterator> input)
            {
            }
        });
        //@formatter:on

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                // Ignore the sink for now since it's hard to extract
                .ignoringFields("datasink")
                .isEqualTo(expected);

        actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(1)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "sys", QualifiedName.of("#", "tableA"), "a");

        Schema schema = Schema.of(col("col1", ResolvedType.of(Type.Int), tableA));
        //@formatter:off
        expected = new TableScan(0, schema, tableA, "System", new IDatasource()
                {
                    @Override
                    public TupleIterator execute(IExecutionContext context)
                    {
                        return null;
                    }
                },
                emptyList());
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                // Ignore datasource since that is from a class not reachable from here
                .ignoringFields("datasource")
                .isEqualTo(expected);
    }

    @Test
    void test_table_function()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from range(1, 100) a ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference range = new TableSourceReference(0, TableSourceReference.Type.FUNCTION, "", QualifiedName.of("range"), "a");

        IPhysicalPlan expected = new TableFunctionScan(0, Schema.of(col("Value", ResolvedType.of(Type.Int), range)), range, "sys", "System", SystemCatalog.get()
                .getTableFunction("range"), asList(intLit(1), intLit(100)), emptyList());

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Random.class, Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_order_by()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "order by col DESC";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));

        //@formatter:off
        IPhysicalPlan expected = 
                new Sort(
                    1,
                    new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                    asList(sortItem(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK), Order.DESC, NullOrder.UNDEFINED)));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_order_by_no_push_down_when_multiple_table_sources_are_sorted()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "cross join tableB b "
                + "order by a.col DESC, b.col2";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public IDatasource getScanDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
            {
                IDatasource ds = super.getScanDataSource(session, catalogAlias, table, data);

                if (!data.getSortItems()
                        .isEmpty())
                {
                    fail("No push down should be possible when sorting on multiple table sources");
                }

                return ds;
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        IPhysicalPlan expected =
                new Sort(
                    3,
                    NestedLoop.innerJoin(
                        2,
                        new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                        new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                        null,
                        false),
                    asList(sortItem(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK), Order.DESC, NullOrder.UNDEFINED),
                            sortItem(cre("col2", tableB, CoreColumn.Type.NAMED_ASTERISK), Order.ASC, NullOrder.UNDEFINED)));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_order_by_no_push_down_when_not_top_table_source_are_sorted()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "cross join tableB b "
                + "order by b.col2";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public IDatasource getScanDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
            {
                IDatasource ds = super.getScanDataSource(session, catalogAlias, table, data);

                if (!data.getSortItems()
                        .isEmpty())
                {
                    fail("No push down should be possible when sorting on non top table sources");
                }

                return ds;
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        IPhysicalPlan expected =
                new Sort(
                    3,
                    NestedLoop.innerJoin(
                        2,
                        new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                        new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                        null,
                        false),
                    asList(sortItem(cre("col2", tableB, CoreColumn.Type.NAMED_ASTERISK), Order.ASC, NullOrder.UNDEFINED)));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_order_by_with_catalog_support()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "order by col DESC";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public IDatasource getScanDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
            {
                IDatasource ds = super.getScanDataSource(session, catalogAlias, table, data);

                // Fake consumption of sort items
                data.getSortItems()
                        .clear();

                return ds;
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));

        //@formatter:off
        IPhysicalPlan expected = new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList());
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_order_by_with_catalog_support_not_consuming_all_items()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "order by col DESC, col2";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public IDatasource getScanDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
            {
                IDatasource ds = super.getScanDataSource(session, catalogAlias, table, data);

                // Fake consumption of one sort item
                data.getSortItems()
                        .remove(0);

                return ds;
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        try
        {
            queryStatement = StatementPlanner.plan(session, queryStatement);
            fail("Should fail with complie exception");
        }
        catch (CompileException e)
        {
            assertTrue(e.getMessage()
                    .contains("Sort items must be totally consumed or left as is."), e.getMessage());
        }
    }

    @Test
    void test_sub_query_expression()
    {
        //@formatter:off
        String query = ""
                + "select *, ("
                + "  select col1 "
                + "  from tableB b "
                + ") \"values\" "
                + "from tableA a ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        IPhysicalPlan expected = new Projection(
                5,
                NestedLoop.leftJoin(
                    4,
                    new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                    Assert.maxRowCount(
                        3,
                        new Projection(
                            2,
                            new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                            Schema.of(
                                nast("__expr0", ResolvedType.ANY, "", tableB, true, "col1")
                            ),
                            asList(new AliasExpression(cre("col1", tableB, CoreColumn.Type.NAMED_ASTERISK), "__expr0", true)),
                            null),
                        1),
                    null,
                    false),
                Schema.of(
                    ast("", "*", tableA),
                    nast("values", ResolvedType.ANY, "", tableB, false, "col1")
                ),
                asList(new AsteriskExpression(QualifiedName.EMPTY, null, Set.of(tableA)),
                        new AliasExpression(cre("__expr0", tableB, "col1", CoreColumn.Type.NAMED_ASTERISK), "values")),
                null);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class, Random.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_sub_query_expression_with_switched_inputs_with_for()
    {
        //@formatter:off
        String query = ""
                + "select *, ("
                + "  select col1, col2 "
                + "  from (b) b "
                + "  for object_array "
                + ") \"values\" "
                + "from tableA a "
                + "inner populate join tableB b "
                + "  on b.col = a.col";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap());
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");
        TableSourceReference e_b = new TableSourceReference(2, TableSourceReference.Type.EXPRESSION, "", QualifiedName.of("b"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        Schema e_bExpectedSchema = Schema.of(ast("b", e_b.withParent(tableB)));

        //@formatter:off
        Schema objectArraySchema = Schema.of(
                nast("col1", ResolvedType.of(Type.Any), e_b.withParent(tableB)),
                nast("col2", ResolvedType.of(Type.Any), e_b.withParent(tableB))
        );

        IPhysicalPlan expected = new Projection(
                7,
                NestedLoop.leftJoin(
                    6,
                    new HashMatch(
                        2,
                        new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                        new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                        List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                        List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                        new ExpressionPredicate(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK))),
                        "b",
                        false,
                        false),
                    new OperatorFunctionScan(
                        5,
                        new Projection(
                            4,
                            new ExpressionScan(
                                3,
                                e_b.withParent(tableB),
                                e_bExpectedSchema,
                                ocre("b", tableB, ResolvedType.table(expectedSchemaB), CoreColumn.Type.POPULATED)),
                            Schema.of(
                                nast("col1", ResolvedType.ANY, e_b.withParent(tableB)),
                                nast("col2", ResolvedType.ANY, e_b.withParent(tableB))
                            ),
                            asList(cre("col1", e_b.withParent(tableB), CoreColumn.Type.NAMED_ASTERISK),
                                    cre("col2", e_b.withParent(tableB), CoreColumn.Type.NAMED_ASTERISK)),
                            null),
                        SystemCatalog.get().getOperatorFunction("object_array"),
                        "sys",
                        Schema.of(col("__expr0", ResolvedType.table(objectArraySchema), true))),
                    asSet(pop("b", ResolvedType.table(expectedSchemaB), tableB)),
                    null,
                    SchemaUtils.joinSchema(expectedSchemaA, expectedSchemaB, "b")),
                Schema.of(
                    ast("", "*", null),
                    col("values", ResolvedType.table(objectArraySchema))
                ),
                asList(new AsteriskExpression(QualifiedName.EMPTY, null, Set.of(tableA, tableB)),
                        new AliasExpression(ce("__expr0", ResolvedType.table(objectArraySchema)), "values")),
                null);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Random.class, Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_join()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "left join tableB b "
                + "  on b.col = a.col "
                + "  and a.active "
                + "  and b.active ";
               
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        
        SeekPredicate expectedSeekPredicate = new SeekPredicate(1,
                new Index(QualifiedName.of("tableB"), asList("col"), ColumnsType.ANY_IN_ORDER), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)))));

        IPhysicalPlan expected = new HashMatch(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new IndexSeek(1, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList()),
                    new ExpressionPredicate(eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))),
                List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))
                ),
                null,
                true,
                true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_force_no_index_join()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "left join tableB b with (forceNoIndex=true) "
                + "  on b.col = a.col "
                + "  and a.active "
                + "  and b.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        
        IPhysicalPlan expected = new HashMatch(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), List.of(new Option(OptionInfo.FORCE_NO_INDEX.getName(), LiteralBooleanExpression.TRUE))),
                    new ExpressionPredicate(eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))),
                List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                            cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))
                ),
                null,
                true,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_that_not_in_expression_isnt_used_as_indexed_predicate_push_down()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col not in (1,2,3) ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        IPhysicalPlan expected =
                new Filter(
                    1,
                    new TableScan(0, expectedSchemaB, tableB, "test", t.scanDataSources.get(0), emptyList()),
                    new ExpressionPredicate(in(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), asList(intLit(1), intLit(2), intLit(3)), true)));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_that_not_equal_isnt_used_as_indexed_predicate_push_down()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col != 3 ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        IPhysicalPlan expected =
                new Filter(
                    1,
                    new TableScan(0, expectedSchemaB, tableB, "test", t.scanDataSources.get(0), emptyList()),
                    new ExpressionPredicate(neq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), intLit(3))));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_predicate_push_down_with_in_expression()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col in (1,2,3) ";
        //@formatter:on

        TestCatalog t = new TestCatalog(Map.of(QualifiedName.of("tableB"), Set.of("col", "col2")))
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        SeekPredicate expectedSeekPredicate = new SeekPredicate(0,
                new Index(QualifiedName.of("tableB"), asList("col"), ColumnsType.ANY_IN_ORDER), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(intLit(1), intLit(2), intLit(3)))), true);

        IPhysicalPlan expected = new IndexSeek(0, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList());
        //@formatter:on

        //@formatter:off
        assertEquals(0, t.consumedPredicate.size());
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_predicate_push_down_with_in_expression_wildcard_index()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col in (1,2,3) ";
        //@formatter:on

        TestCatalog t = new TestCatalog(Map.of(QualifiedName.of("tableB"), Set.of("col", "col2")))
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, emptyList(), ColumnsType.WILDCARD)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        SeekPredicate expectedSeekPredicate = new SeekPredicate(0,
                new Index(QualifiedName.of("tableB"), emptyList(), ColumnsType.WILDCARD), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(intLit(1), intLit(2), intLit(3)))), true);

        IPhysicalPlan expected = new IndexSeek(0, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList());
        //@formatter:on

        //@formatter:off
        assertEquals(0, t.consumedPredicate.size());
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_predicate_push_down_with_in_expression_all_index()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col in (1,2,3) ";
        //@formatter:on

        TestCatalog t = new TestCatalog(Map.of(QualifiedName.of("tableB"), Set.of("col", "col2")))
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, List.of("COL"), ColumnsType.ALL)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        SeekPredicate expectedSeekPredicate = new SeekPredicate(0,
                new Index(QualifiedName.of("tableB"),  List.of("COL"), ColumnsType.ALL), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(intLit(1), intLit(2), intLit(3)))), true);

        IPhysicalPlan expected = new IndexSeek(0, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList());
        //@formatter:on

        //@formatter:off
        assertEquals(0, t.consumedPredicate.size());
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_predicate_push_down_with_equal_expression()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col = 3 "
                + "and col2 = 10 ";
        //@formatter:on

        // NOTE! We consume col as predicate push down but the index should pick it up
        TestCatalog t = new TestCatalog(Map.of(QualifiedName.of("tableB"), Set.of("col", "col2")))
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        SeekPredicate expectedSeekPredicate = new SeekPredicate(0,
                new Index(QualifiedName.of("tableB"), asList("col"), ColumnsType.ANY_IN_ORDER), List.of(
                        new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(intLit(3)))
                        ), true);

        IPhysicalPlan expected = new IndexSeek(0, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList());
        //@formatter:on

        //@formatter:off
        assertEquals(1, t.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(QualifiedName.of("col2"), IPredicate.Type.COMPARISION, asList(intLit(10)))
                ), t.consumedPredicate.get(QualifiedName.of("tableB")));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_predicate_push_down_with_equal_expression_multi_column_index()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableB b "
                + "where col = 3 "
                + "and col2 = 10 ";
        //@formatter:on

        Index index = new Index(QualifiedName.of("tableB"), asList("col", "col2"), ColumnsType.ANY_IN_ORDER);

        // NOTE! We consume col as predicate push down but the index should pick it up
        TestCatalog t = new TestCatalog(Map.of(QualifiedName.of("tableB"), Set.of("col", "col2")))
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(index));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableB = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        SeekPredicate expectedSeekPredicate = new SeekPredicate(0, index, List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(intLit(3))),
                new SeekPredicate.SeekPredicateItem("col2", cre("col2", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(intLit(10)))
                ), true);

        IPhysicalPlan expected = new IndexSeek(0, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList());
        //@formatter:on

        //@formatter:off
        assertEquals(0, t.consumedPredicate.size());
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_join_with_force_nested_loop()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "left join tableB b "
                + "  on b.col = a.col "
                + "  and a.active "
                + "  and b.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        session.setSystemProperty(QuerySession.FORCE_NESTED_LOOP, ValueVector.literalBoolean(true, 1));

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        //@formatter:off
        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        SeekPredicate expectedSeekPredicate = new SeekPredicate(1,
                new Index(QualifiedName.of("tableB"), asList("col"), ColumnsType.ANY_IN_ORDER), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)))));
        
        IPhysicalPlan expected = NestedLoop.leftJoin(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new IndexSeek(1, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList()),
                    new ExpressionPredicate(eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))
                ),
                null,
                true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_join_with_all_type()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "inner join tableB b "
                + "  on b.col = a.col "
                + "  and b.active = a.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    //@formatter:off
                    return new TableSchema(Schema.EMPTY, asList(
                            new Index(table, asList("col2", "col3"), ColumnsType.ANY),
                            new Index(table, asList("col4", "col5"), ColumnsType.ANY_IN_ORDER),
                            new Index(table, asList("col", "active"), ColumnsType.ALL)));
                    //@formatter:on
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        SeekPredicate expectedSeekPredicate = new SeekPredicate(1,
                new Index(QualifiedName.of("tableB"), asList("col", "active"), ColumnsType.ALL), List.of(
                    new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK))),
                    new SeekPredicate.SeekPredicateItem("active", cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK)))));

        IPhysicalPlan expected = new HashMatch(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new IndexSeek(1, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList()),
                List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK), cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                            cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK)))
                ),
                null,
                false,
                true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_join_with_wildcard_type()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "inner join tableB b "
                + "  on b.col = a.col "
                + "  and b.active = a.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    //@formatter:off
                    return new TableSchema(Schema.EMPTY, asList(
                            new Index(table, asList(), ColumnsType.WILDCARD)));
                    //@formatter:on
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        SeekPredicate expectedSeekPredicate = new SeekPredicate(1,
                new Index(QualifiedName.of("tableB"), asList(), ColumnsType.WILDCARD), asList(
                new SeekPredicate.SeekPredicateItem("active", cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK))),
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)))));
        //@formatter:on

        //@formatter:off
        IPhysicalPlan expected = new HashMatch(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new IndexSeek(1, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList()),
                List.of(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK),
                        cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK),
                        cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                            cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK)))
                ),
                null,
                false,
                true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_join_with_index_all_type_and_not_all_columns_present()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "left join tableB b "
                + "  on b.col = a.col "
                + "  and a.active "
                + "  and b.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col", "col2"), ColumnsType.ALL)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        IPhysicalPlan expected = new HashMatch(
                3,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Filter(
                    2,
                    new TableScan(1, expectedSchemaB, tableB, "test", t.scanDataSources.get(1), emptyList()),
                    new ExpressionPredicate(eq(cre("active", tableB, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))),
                List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE))
                ),
                null,
                true,
                false);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_join_with_sub_query_with_join()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "left join ("
                + "  select b.col, count(1) > 0 active "
                + "  from tableB b "
                + "  inner join tableC c"
                + "    on c.col = b.col "
                + "  group by b.col "
                + ") b "
                + "  on b.col = a.col "
                + "  and a.active "
                + "  and b.active ";
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                String tbl = table.toString();
                if (tbl.equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                else if (tbl.equalsIgnoreCase("tableC"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(2, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");
        TableSourceReference tableC = new TableSourceReference(3, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableC"), "c");
        TableSourceReference subQueryB = new TableSourceReference(1, TableSourceReference.Type.SUBQUERY, "", QualifiedName.of("b"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));
        Schema expectedSchemaC = Schema.of(ast("c", tableC));

        //@formatter:off
        SeekPredicate expectedSeekPredicateB = new SeekPredicate(2,
                new Index(QualifiedName.of("tableB"), asList("col"), ColumnsType.ANY_IN_ORDER), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                        List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)))));
        SeekPredicate expectedSeekPredicateC = new SeekPredicate(3,
                new Index(QualifiedName.of("tableC"), asList("col"), ColumnsType.ANY_IN_ORDER), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableC, CoreColumn.Type.NAMED_ASTERISK),
                        List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)))));

        //CSOFF
        IPhysicalPlan expected = new HashMatch(
                6,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new Projection(
                    5,
                    new HashAggregate(
                        4,
                        new HashMatch(
                           3,
                           new IndexSeek(1, expectedSchemaB, tableB, "test", expectedSeekPredicateB, t.seekDataSources.get(0), emptyList()),
                           new IndexSeek(2, expectedSchemaC, tableC, "test", expectedSeekPredicateC, t.seekDataSources.get(1), emptyList()),
                           List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                           List.of(cre("col", tableC, CoreColumn.Type.NAMED_ASTERISK)),
                           new ExpressionPredicate(
                                   eq(cre("col", tableC, CoreColumn.Type.NAMED_ASTERISK), cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK))
                           ),
                           null,
                           false,
                           true),
                           asList(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                           asList(
                                new AggregateWrapperExpression(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), true, false),
                                new AggregateWrapperExpression(new AliasExpression(
                                        new FunctionCallExpression("sys", SystemCatalog.get().getScalarFunction("count"), null, asList(intLit(1))),
                                        "__expr0"), true, true)
                            ),
                           subQueryB
                        ),
                    Schema.of(nast("col", ResolvedType.of(Type.Any), tableB), col("active", ResolvedType.of(Type.Boolean), subQueryB)),
                    asList(
                        cre("col", tableB, 0, CoreColumn.Type.NAMED_ASTERISK),
                        new AliasExpression(
                            new ComparisonExpression(
                                IComparisonExpression.Type.GREATER_THAN,
                                cre("__expr0", subQueryB, 1, ResolvedType.of(Type.Int), CoreColumn.Type.REGULAR),
                                intLit(0)),
                            "active")),
                    subQueryB),
                List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(
                        and(
                            eq(
                                cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                                cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("active", tableA, CoreColumn.Type.NAMED_ASTERISK), LiteralBooleanExpression.TRUE)),
                        eq(
                            cre("active", subQueryB, ResolvedType.of(Type.Boolean), CoreColumn.Type.REGULAR),
                            LiteralBooleanExpression.TRUE))
                ),
                null,
                true,
                true);
        //CSON
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Random.class, Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_indexed_join_multiple_columns_any_in_order()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from tableA a "
                + "inner join tableB b "
                + "  on b.col = a.col "
                + "  and b.col2 = a.col2 ";
               
        //@formatter:on

        TestCatalog t = new TestCatalog(emptyMap())
        {
            @Override
            public TableSchema getTableSchema(IExecutionContext context, String catalogAlias, QualifiedName table, List<Option> options)
            {
                if (table.toString()
                        .equalsIgnoreCase("tableB"))
                {
                    return new TableSchema(Schema.EMPTY, asList(new Index(table, asList("col", "col2"), ColumnsType.ANY_IN_ORDER)));
                }
                return super.getTableSchema(context, catalogAlias, table, options);
            }
        };
        catalogRegistry.registerCatalog("t", t);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference tableA = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableA"), "a");
        TableSourceReference tableB = new TableSourceReference(1, TableSourceReference.Type.TABLE, "", QualifiedName.of("tableB"), "b");

        Schema expectedSchemaA = Schema.of(ast("a", tableA));
        Schema expectedSchemaB = Schema.of(ast("b", tableB));

        //@formatter:off
        SeekPredicate expectedSeekPredicate = new SeekPredicate(1,
                new Index(QualifiedName.of("tableB"), asList("col", "col2"), ColumnsType.ANY_IN_ORDER), List.of(
                new SeekPredicate.SeekPredicateItem("col", cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                        List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK))),
                new SeekPredicate.SeekPredicateItem("col2", cre("col2", tableB, CoreColumn.Type.NAMED_ASTERISK),
                        List.of(cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK)))));

        IPhysicalPlan expected = new HashMatch(
                2,
                new TableScan(0, expectedSchemaA, tableA, "test", t.scanDataSources.get(0), emptyList()),
                new IndexSeek(1, expectedSchemaB, tableB, "test", expectedSeekPredicate, t.seekDataSources.get(0), emptyList()),
                List.of(cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK),
                        cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                List.of(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK),
                        cre("col2", tableB, CoreColumn.Type.NAMED_ASTERISK)),
                new ExpressionPredicate(
                    and(eq(cre("col", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("col", tableA, CoreColumn.Type.NAMED_ASTERISK)),
                            eq(cre("col2", tableB, CoreColumn.Type.NAMED_ASTERISK), cre("col2", tableA, CoreColumn.Type.NAMED_ASTERISK)))
                ),
                null,
                false,
                true);
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from \"table\" "
                + "where col = 10 "         // Comparison  
                + "and col2 in (10,20) "    // In
                + "and col3 like 'string' " // Like
                + "and col4 is null "       // Null
                + "and someFunc() "         // Function call
                + "and @var.contains(col5)";// Function call
                
        //@formatter:on

        // Capture col and "" (someFunc)
        ScalarFunctionInfo someFunc = new ScalarFunctionInfo("someFunc", FunctionInfo.FunctionType.SCALAR)
        {
        };
        TestCatalog catalog = new TestCatalog(ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet("col", "col5", ""))))
        {
            {
                registerFunction(someFunc);
            }
        };

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "");

        //@formatter:off
        Schema expectedSchema = Schema.of(ast("", table));
        
        IPhysicalPlan expected = new Filter(
                1,
                new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList()),
                new ExpressionPredicate(
                    and(
                        and(
                            new InExpression(cre("col2", table, CoreColumn.Type.NAMED_ASTERISK), asList(intLit(10), intLit(20)), false),
                            new LikeExpression(cre("col3", table, CoreColumn.Type.NAMED_ASTERISK), new LiteralStringExpression("string"), false, null)
                        ),
                        new NullPredicateExpression(cre("col4", table, CoreColumn.Type.NAMED_ASTERISK), false)))
                );
        //@formatter:on

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(QualifiedName.of("col5"), IPredicate.Type.FUNCTION_CALL, asList(
                        new FunctionCallExpression(Catalog.SYSTEM_CATALOG_ALIAS, SystemCatalog.get().getScalarFunction("contains"), null, asList(
                                new VariableExpression("var"),
                                cre("col5", table, CoreColumn.Type.NAMED_ASTERISK))))),
                Triple.of(null, IPredicate.Type.FUNCTION_CALL, asList(new FunctionCallExpression("t", someFunc, null, asList()))),
                Triple.of(QualifiedName.of("col"), IPredicate.Type.COMPARISION, asList(intLit(10)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown_inverted_in_expression()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from \"table\" "
                + "where array(10, 20) in (col2) ";    // In
        //@formatter:on

        // Capture col2
        TestCatalog catalog = new TestCatalog(ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet("col2", ""))));

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "");

        Schema expectedSchema = Schema.of(ast("", table));
        IPhysicalPlan expected = new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList());

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(null, IPredicate.Type.UNDEFINED, asList(in(new LiteralArrayExpression(VectorTestUtils.vv(Type.Int, 10, 20)),
                        asList(cre("col2", table, CoreColumn.Type.NAMED_ASTERISK)), false)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown_inverted_in_expression_multiple_args()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from \"table\" "
                + "where array(10, 20) in (col2, 10) ";    // In that is not pushable
        //@formatter:on

        // Capture undefined
        TestCatalog catalog = new TestCatalog(ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet(""))));

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "");

        Schema expectedSchema = Schema.of(ast("", table));
        IPhysicalPlan expected = new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList());

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(null, IPredicate.Type.UNDEFINED, asList(in(new LiteralArrayExpression(VectorTestUtils.vv(Type.Int, 10, 20)),
                        asList(cre("col2", table, CoreColumn.Type.NAMED_ASTERISK), intLit(10)), false)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown_inverted_in_expression_with_not()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from \"table\" "
                + "where array(10, 20) not in (col2) ";    // In
        //@formatter:on

        // Capture col2
        TestCatalog catalog = new TestCatalog(ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet("col2", ""))));

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "");

        Schema expectedSchema = Schema.of(ast("", table));
        IPhysicalPlan expected = new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList());

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(null, IPredicate.Type.UNDEFINED, asList(in(new LiteralArrayExpression(VectorTestUtils.vv(Type.Int, 10, 20)),
                        asList(cre("col2", table, CoreColumn.Type.NAMED_ASTERISK)), true)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown_2()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from \"table\" t "
                + "where t.map.col1 < 10 "             // Comparison  
                + "and t.map.col2 in (10,20) "         // In
                + "and t.map.col3 not in (10,20) "     // Not In
                + "and t.map.col4 like 'string' "      // Like
                + "and t.map.col5 not like 'string' "  // Not Like
                + "and t.map.col6 is null "            // Null
                + "and t.map.col7 is not null "        // Not Null
                + "and (col8 > 10 or col9 < 20) "      // Undefined
                + "and someFunc() ";                   // Function call
                
        //@formatter:on

        // Capture all predicates
        ScalarFunctionInfo someFunc = new ScalarFunctionInfo("someFunc", FunctionInfo.FunctionType.SCALAR)
        {
        };
        TestCatalog catalog = new TestCatalog(
                ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet("map.col1", "map.col2", "map.col3", "map.col4", "map.col5", "map.col6", "map.col7", ""))))
        {
            {
                registerFunction(someFunc);
            }
        };

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "t");

        Schema expectedSchema = Schema.of(ast("t", table));
        IPhysicalPlan expected = new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList());

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(null, IPredicate.Type.FUNCTION_CALL, asList(new FunctionCallExpression("t", someFunc, null, asList()))),
                Triple.of(null, IPredicate.Type.UNDEFINED, asList(or(gt(cre("col8", table, CoreColumn.Type.NAMED_ASTERISK), intLit(10)),
                        lt(cre("col9", table, CoreColumn.Type.NAMED_ASTERISK), intLit(20))))),
                Triple.of(QualifiedName.of("map", "col7"), IPredicate.Type.NULL, asList(new LiteralStringExpression("NOT NULL"))),
                Triple.of(QualifiedName.of("map", "col6"), IPredicate.Type.NULL, asList(new LiteralStringExpression("NULL"))),
                Triple.of(QualifiedName.of("map", "col5"), IPredicate.Type.LIKE, asList(new LiteralStringExpression("NOT"), new LiteralStringExpression("string"))),
                Triple.of(QualifiedName.of("map", "col4"), IPredicate.Type.LIKE, asList(new LiteralStringExpression(""), new LiteralStringExpression("string"))),
                Triple.of(QualifiedName.of("map", "col3"), IPredicate.Type.IN, asList(new LiteralStringExpression("NOT"), intLit(10), intLit(20))),
                Triple.of(QualifiedName.of("map", "col2"), IPredicate.Type.IN, asList(new LiteralStringExpression(""), intLit(10), intLit(20))),
                Triple.of(QualifiedName.of("map", "col1"), IPredicate.Type.COMPARISION, asList(intLit(10)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown_with_analyze()
    {
        //@formatter:off
        String query = ""
                + "analyze select * "
                + "from \"table\" "
                + "where col = 10 "         // Comparison  
                + "and col2 in (10,20) "    // In
                + "and col3 like 'string' " // Like
                + "and col4 is null "       // Null
                + "and someFunc() ";        // Function call
                
        //@formatter:on

        // Capture col and "" (someFunc)
        ScalarFunctionInfo someFunc = new ScalarFunctionInfo("someFunc", FunctionInfo.FunctionType.SCALAR)
        {
        };
        TestCatalog catalog = new TestCatalog(ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet("col", ""))))
        {
            {
                registerFunction(someFunc);
            }
        };

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "");

        //@formatter:off
        Schema expectedSchema = Schema.of(ast("", table));
        
        IPhysicalPlan expected = new DescribePlan(
                4,
                new AnalyzeInterceptor(
                    3,
                    new Filter(
                        2,
                        new AnalyzeInterceptor(
                            1,
                            new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList())
                        ),
                        new ExpressionPredicate(
                            and(
                                and(
                                    new InExpression(cre("col2", table, CoreColumn.Type.NAMED_ASTERISK), asList(intLit(10), intLit(20)), false),
                                    new LikeExpression(cre("col3", table, CoreColumn.Type.NAMED_ASTERISK), new LiteralStringExpression("string"), false, null)
                                ),
                                new NullPredicateExpression(cre("col4", table, CoreColumn.Type.NAMED_ASTERISK), false)))
                        )),
                true);
        //@formatter:on

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(null, IPredicate.Type.FUNCTION_CALL, asList(new FunctionCallExpression("t", someFunc, null, asList()))),
                Triple.of(QualifiedName.of("col"), IPredicate.Type.COMPARISION, asList(intLit(10)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        // System.out.println(actual.print(0));
        // System.out.println(expected.print(0));

        Assertions.assertThat(actual)
                .usingRecursiveComparison()
                .ignoringFieldsOfTypes(Location.class)
                .isEqualTo(expected);

        assertEquals(expected, actual);
    }

    @Test
    void test_predicate_pushdown_all_filters_consumed()
    {
        //@formatter:off
        String query = ""
                + "select * "
                + "from \"table\" "
                + "where col = 10 "         // Comparison  
                + "and someFunc() ";        // Function call
                
        //@formatter:on

        // Capture col and "" (someFunc)
        ScalarFunctionInfo someFunc = new ScalarFunctionInfo("someFunc", FunctionInfo.FunctionType.SCALAR)
        {
        };
        TestCatalog catalog = new TestCatalog(ofEntries(entry(QualifiedName.of("table"), CollectionUtils.asSet("col", ""))))
        {
            {
                registerFunction(someFunc);
            }
        };

        catalogRegistry.registerCatalog("t", catalog);

        QueryStatement queryStatement = parse(query);
        queryStatement = StatementPlanner.plan(session, queryStatement);

        IPhysicalPlan actual = ((PhysicalStatement) queryStatement.getStatements()
                .get(0)).getPlan();

        TableSourceReference table = new TableSourceReference(0, TableSourceReference.Type.TABLE, "", QualifiedName.of("table"), "");

        //@formatter:off
        Schema expectedSchema = Schema.of(ast("", table));
        
        IPhysicalPlan expected = new TableScan(0, expectedSchema, table, "test", catalog.scanDataSources.get(0), emptyList());
        //@formatter:on

        //@formatter:off
        assertEquals(1, catalog.consumedPredicate.size());
        assertEquals(asList(
                Triple.of(null, IPredicate.Type.FUNCTION_CALL, asList(new FunctionCallExpression("t", someFunc, null, asList()))),
                Triple.of(QualifiedName.of("col"), IPredicate.Type.COMPARISION, asList(intLit(10)))
                ), catalog.consumedPredicate.get(QualifiedName.of("table")));
        //@formatter:on

        assertEquals(expected, actual);
    }

    private QueryStatement parse(String query)
    {
        return PARSER.parseQuery(query, null);
    }

    static class TestCatalog extends Catalog
    {
        final Map<QualifiedName, Set<String>> predicateColumnsToConsume;
        final Map<QualifiedName, List<Triple<QualifiedName, IPredicate.Type, List<IExpression>>>> consumedPredicate = new HashMap<>();
        final List<IDatasource> scanDataSources = new ArrayList<>();
        final List<IDatasource> seekDataSources = new ArrayList<>();
        /** The topCount seen by each getScanDataSource/getSeekDataSource call, in call order. -1 means no TOP was pushed down. */
        final List<Integer> topCounts = new ArrayList<>();

        public TestCatalog(Map<QualifiedName, Set<String>> predicateColumnsToConsume)
        {
            super("test");
            this.predicateColumnsToConsume = predicateColumnsToConsume;
        }

        @Override
        public IDatasource getSeekDataSource(IQuerySession session, String catalogAlias, ISeekPredicate seekPredicate, DatasourceData data)
        {
            return getDataSource(session, seekPredicate.getIndex()
                    .getTable(), data, seekPredicate);
        }

        @Override
        public IDatasource getScanDataSource(IQuerySession session, String catalogAlias, QualifiedName table, DatasourceData data)
        {
            return getDataSource(session, table, data, null);
        }

        private IDatasource getDataSource(IQuerySession session, QualifiedName table, DatasourceData data, ISeekPredicate seekPredicate)
        {
            topCounts.add(data.getTopCount());
            Set<String> predicateColumnsToConsume = this.predicateColumnsToConsume.getOrDefault(table, emptySet());

            Iterator<IPredicate> it = data.getPredicates()
                    .iterator();
            while (it.hasNext())
            {
                IPredicate pair = it.next();
                String col = getIfNull(pair.getQualifiedColumn(), QualifiedName.EMPTY).toString();
                if (predicateColumnsToConsume.contains(col))
                {
                    List<IExpression> value = null;
                    switch (pair.getType())
                    {
                        case COMPARISION:
                            value = asList(pair.getComparisonExpression());
                            break;
                        case IN:
                            value = new ArrayList<>();
                            value.add(new LiteralStringExpression(pair.getInExpression()
                                    .isNot() ? "NOT"
                                            : ""));
                            value.addAll(pair.getInExpression()
                                    .getArguments());
                            break;
                        case LIKE:
                            value = asList(new LiteralStringExpression(pair.getLikeExpression()
                                    .isNot() ? "NOT"
                                            : ""),
                                    pair.getLikeExpression()
                                            .getPatternExpression());
                            break;
                        case NULL:
                            value = asList(new LiteralStringExpression(pair.getNullPredicateExpression()
                                    .isNot() ? "NOT NULL"
                                            : "NULL"));
                            break;
                        case FUNCTION_CALL:
                            value = asList(pair.getFunctionCallExpression());
                            break;
                        case UNDEFINED:
                            value = asList(pair.getUndefinedExpression());
                            break;
                        default:
                            break;
                    }

                    consumedPredicate.computeIfAbsent(table, k -> new ArrayList<>())
                            .add(Triple.of(pair.getQualifiedColumn(), pair.getType(), value));
                    it.remove();
                }

            }

            IDatasource ds = new IDatasource()
            {
                @Override
                public TupleIterator execute(IExecutionContext context)
                {
                    return null;
                }
            };

            if (seekPredicate != null)
            {
                seekDataSources.add(ds);
            }
            else
            {
                scanDataSources.add(ds);
            }
            return ds;
        }
    }
}
