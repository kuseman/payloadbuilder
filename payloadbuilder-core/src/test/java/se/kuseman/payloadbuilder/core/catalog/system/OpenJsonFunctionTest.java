package se.kuseman.payloadbuilder.core.catalog.system;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import org.apache.commons.lang3.mutable.MutableBoolean;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import se.kuseman.payloadbuilder.api.catalog.Column;
import se.kuseman.payloadbuilder.api.catalog.FunctionInfo.Arity;
import se.kuseman.payloadbuilder.api.catalog.Option;
import se.kuseman.payloadbuilder.api.catalog.Schema;
import se.kuseman.payloadbuilder.api.catalog.TableFunctionInfo;
import se.kuseman.payloadbuilder.api.catalog.TableFunctionInfo.FunctionData;
import se.kuseman.payloadbuilder.api.execution.IExecutionContext;
import se.kuseman.payloadbuilder.api.execution.TupleIterator;
import se.kuseman.payloadbuilder.api.execution.TupleVector;
import se.kuseman.payloadbuilder.api.expression.IExpression;
import se.kuseman.payloadbuilder.core.physicalplan.APhysicalPlanTest;
import se.kuseman.payloadbuilder.test.VectorTestUtils;

/** Test of {@link OpenJsonFunction} */
class OpenJsonFunctionTest extends APhysicalPlanTest
{
    private final TableFunctionInfo f = SystemCatalog.get()
            .getTableFunction("openjson");

    @Test
    void test_empty_on_null()
    {
        assertEquals(Arity.ONE, f.arity());
        TupleIterator it = f.execute(context, "", asList(e("null")), new FunctionData(0, emptyList()));
        assertFalse(it.hasNext());
    }

    @Test
    void test_empty_object()
    {
        TupleIterator it = f.execute(context, "", asList(e("'{}'")), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            assertEquals(Schema.EMPTY, next.getSchema());

            rowCount += next.getRowCount();
        }

        try
        {
            it.next();
            fail("Should throw NoSuchElementException");
        }
        catch (NoSuchElementException e)
        {
        }

        it.close();

        assertEquals(1, rowCount);
    }

    @Test
    void test_object()
    {
        TupleIterator it = f.execute(context, "", asList(e("'{ \"key\": 123 }'")), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            VectorTestUtils.assertTupleVectorsEquals(TupleVector.of(Schema.of(Column.of("key", Column.Type.Any)), List.of(VectorTestUtils.vv(Column.Type.Any, 123))), next);
            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(1, rowCount);
    }

    @Test
    void test_empty_array()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[]'")), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            assertEquals(Schema.EMPTY, next.getSchema());

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(0, rowCount);
    }

    @Test
    void test_array_object()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[{ \"key\": 123 },{ \"key2\": 456}]'")), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("key", Column.Type.Any), Column.of("key2", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, 123, null),
                            VectorTestUtils.vv(Column.Type.Any, null, 456)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(2, rowCount);
    }

    @Test
    void test_array_object_batch_size()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[{ \"key\": 123 },{ \"key2\": 456}]'")), new FunctionData(0, List.of(new Option(IExecutionContext.BATCH_SIZE, intLit(1)))));

        int batchCount = 0;
        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            batchCount++;

            if (batchCount == 1)
            {
                //@formatter:off
                VectorTestUtils.assertTupleVectorsEquals(
                        TupleVector.of(Schema.of(Column.of("key", Column.Type.Any)), List.of(
                                VectorTestUtils.vv(Column.Type.Any, 123)
                                )), next);
                //@formatter:on
            }
            else
            {
                //@formatter:off
                VectorTestUtils.assertTupleVectorsEquals(
                        TupleVector.of(Schema.of(Column.of("key2", Column.Type.Any)), List.of(
                                VectorTestUtils.vv(Column.Type.Any, 456)
                                )), next);
                //@formatter:on
            }
            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(2, rowCount);
        assertEquals(2, batchCount);
    }

    @Test
    void test_array_object_empty_row()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[{ \"key\": 123 },{ \"key2\": 456},{}]'")), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("key", Column.Type.Any), Column.of("key2", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, 123, null, null),
                            VectorTestUtils.vv(Column.Type.Any, null, 456, null)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(3, rowCount);
    }

    @Test
    void test_pointer_not_found()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[{ \"key\": 123 },{ \"key2\": 456},{}]'")), new FunctionData(0, List.of(new Option(OpenJsonFunction.JSONPATH.getName(), e("'/none'")))));

        assertFalse(it.hasNext());
        it.close();
    }

    @Test
    void test_pointer_to_array()
    {
        TupleIterator it = f.execute(context, "", asList(e("'{\"rows\": [{ \"key\": 123 },{ \"key2\": 456},{}], \"otherData\": { \"key\":234 }}'")),
                new FunctionData(0, List.of(new Option(OpenJsonFunction.JSONPATH.getName(), e("'/rows'")))));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("key", Column.Type.Any), Column.of("key2", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, 123, null, null),
                            VectorTestUtils.vv(Column.Type.Any, null, 456, null)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(3, rowCount);
    }

    @Test
    void test_pointer_to_object()
    {
        TupleIterator it = f.execute(context, "", asList(e("'{\"otherData\": { \"key\":234 }, \"row\": { \"key\": 123 }}'")),
                new FunctionData(0, List.of(new Option(OpenJsonFunction.JSONPATH.getName(), e("'/row'")))));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("key", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, 123)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(1, rowCount);
    }

    @Test
    void test_pointer_to_empty_object()
    {
        TupleIterator it = f.execute(context, "", asList(e("'{\"otherData\": { \"key\":234 }, \"row\": {}}'")),
                new FunctionData(0, List.of(new Option(OpenJsonFunction.JSONPATH.getName(), e("'/row'")))));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();
            assertEquals(Schema.EMPTY, next.getSchema());
            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(1, rowCount);
    }

    @Test
    void test_pointer_to_empty_array()
    {
        TupleIterator it = f.execute(context, "", asList(e("'{\"otherData\": { \"key\":234 }, \"rows\": []}'")),
                new FunctionData(0, List.of(new Option(OpenJsonFunction.JSONPATH.getName(), e("'/rows'")))));

        assertFalse(it.hasNext());
        assertFalse(it.hasNext());
        it.close();
    }

    @Test
    void test_array_mixed_values()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[{ \"key\": 123 },{ \"key2\": 456},{}, true]'")), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("Value", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, Map.of("key", 123), Map.of("key2", 456), Map.of(), true)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(4, rowCount);
    }

    @Test
    void test_array_broken_json_last()
    {
        TupleIterator it = f.execute(context, "", asList(e("'[{ \"key\": 123 },{ \"key2\": 456},{}, true'")), new FunctionData(0, emptyList()));

        try
        {
            it.hasNext();
            fail("Should fail");
        }
        catch (IllegalArgumentException e)
        {
            assertTrue(e.getMessage()
                    .contains("Error reading JSON"), e.getMessage());
        }
    }

    @Test
    void test_reader_gets_picked_up()
    {
        MutableBoolean closed = new MutableBoolean(false);
        IExpression arg = Mockito.mock(IExpression.class);
        StringReader reader = new StringReader("[{ \"key\": 123 },{ \"key2\": 456},{}, true]")
        {
            @Override
            public void close()
            {
                closed.setTrue();
                super.close();
            }
        };

        Mockito.when(arg.eval(Mockito.any()))
                .thenReturn(VectorTestUtils.vv(Column.Type.Any, reader));

        TupleIterator it = f.execute(context, "", asList(arg), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            assertTrue(it.hasNext());

            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("Value", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, Map.of("key", 123), Map.of("key2", 456), Map.of(), true)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(4, rowCount);
        assertTrue(closed.isTrue());
    }

    @Test
    void test_inputstream_gets_picked_up()
    {
        MutableBoolean closed = new MutableBoolean(false);
        IExpression arg = Mockito.mock(IExpression.class);
        ByteArrayInputStream baos = new ByteArrayInputStream("""
                [{ "key": 123 },{ "key2": "åäö"},{}, true]

                """.getBytes(StandardCharsets.UTF_8))
        {
            @Override
            public void close() throws IOException
            {
                closed.setTrue();
                super.close();
            }
        };

        Mockito.when(arg.eval(Mockito.any()))
                .thenReturn(VectorTestUtils.vv(Column.Type.Any, baos));

        TupleIterator it = f.execute(context, "", asList(arg), new FunctionData(0, emptyList()));

        int rowCount = 0;
        while (it.hasNext())
        {
            assertTrue(it.hasNext());

            TupleVector next = it.next();

            //@formatter:off
            VectorTestUtils.assertTupleVectorsEquals(
                    TupleVector.of(Schema.of(Column.of("Value", Column.Type.Any)), List.of(
                            VectorTestUtils.vv(Column.Type.Any, Map.of("key", 123), Map.of("key2", "åäö"), Map.of(), true)
                            )), next);
            //@formatter:on

            rowCount += next.getRowCount();
        }
        it.close();

        assertEquals(4, rowCount);
        assertTrue(closed.isTrue());
    }

    @Test
    void test_pointer_to_object_with_following_siblings()
    {
        // Regression: the fields after the target object was returned as an extra row
        List<TupleVector> result = run("{ \"o\": { \"a\": 1 }, \"s\": { \"x\": 2 }, \"t\": 3 }", new Option(OpenJsonFunction.JSONPATH.getName(), e("'/o'")));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, 1)
                        )), result.get(0));
        //@formatter:on

        // Same with a nested pointer
        result = run("{ \"p\": { \"o\": { \"a\": 1 }, \"s\": { \"x\": 2 } }, \"t\": { \"a\": 3 } }", new Option(OpenJsonFunction.JSONPATH.getName(), e("'/p/o'")));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, 1)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_values_object()
    {
        List<TupleVector> result = run("{ \"1000-01\": { \"a\": 1 }, \"1000-02\": { \"a\": 2, \"b\": 3 } }", unpivot("values"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("a", Column.Type.Any), Column.of("b", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, 1, 2),
                        VectorTestUtils.vv(Column.Type.Any, null, 3)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_entries_object_with_pointer()
    {
        // Sibling field after the target must not be included
        List<TupleVector> result = run("{ \"meta\": 1, \"orders\": { \"1000-01\": { \"a\": 1 }, \"1000-02\": { \"a\": 2 } }, \"other\": { \"x\": { \"a\": 3 } } }",
                new Option(OpenJsonFunction.JSONPATH.getName(), e("'/orders'")), unpivot("entries"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "1000-01", "1000-02"),
                        VectorTestUtils.vv(Column.Type.Any, 1, 2)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_keyvalue_object()
    {
        List<TupleVector> result = run("{ \"1000-01\": { \"a\": 1 }, \"1000-02\": { \"a\": 2 } }", unpivot("KeyValue"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("Value", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "1000-01", "1000-02"),
                        VectorTestUtils.vv(Column.Type.Any, Map.of("a", 1), Map.of("a", 2))
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_mixed_values_falls_back_to_value_column()
    {
        List<TupleVector> result = run("{ \"a\": 1, \"b\": { \"x\": 2 } }", unpivot("entries"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("Value", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "a", "b"),
                        VectorTestUtils.vv(Column.Type.Any, 1, Map.of("x", 2))
                        )), result.get(0));
        //@formatter:on

        result = run("{ \"a\": 1, \"b\": { \"x\": 2 } }", unpivot("values"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Value", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, 1, Map.of("x", 2))
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_entries_key_column_wins_on_collision()
    {
        List<TupleVector> result = run("{ \"k1\": { \"key\": 1, \"a\": 2 } }", unpivot("entries"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "k1"),
                        VectorTestUtils.vv(Column.Type.Any, 2)
                        )), result.get(0));
        //@formatter:on

        // Renaming the key column shows both
        result = run("{ \"k1\": { \"key\": 1, \"a\": 2 } }", unpivot("entries"), new Option(OpenJsonFunction.UNPIVOTKEY.getName(), e("'orderNo'")));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("orderNo", Column.Type.Any), Column.of("key", Column.Type.Any), Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "k1"),
                        VectorTestUtils.vv(Column.Type.Any, 1),
                        VectorTestUtils.vv(Column.Type.Any, 2)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_array_uses_index_as_key()
    {
        List<TupleVector> result = run("[{ \"a\": 1 }, { \"a\": 2 }]", unpivot("entries"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, 0, 1),
                        VectorTestUtils.vv(Column.Type.Any, 1, 2)
                        )), result.get(0));
        //@formatter:on

        // Values on an array is the same as no unpivot
        result = run("[{ \"a\": 1 }, { \"a\": 2 }]", unpivot("values"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, 1, 2)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_batch_size()
    {
        List<TupleVector> result = run("{ \"k1\": { \"a\": 1 }, \"k2\": { \"b\": 2 }, \"k3\": 3 }", unpivot("entries"), new Option(IExecutionContext.BATCH_SIZE, intLit(2)));

        //@formatter:off
        assertEquals(2, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("a", Column.Type.Any), Column.of("b", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "k1", "k2"),
                        VectorTestUtils.vv(Column.Type.Any, 1, null),
                        VectorTestUtils.vv(Column.Type.Any, null, 2)
                        )), result.get(0));
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("Value", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "k3"),
                        VectorTestUtils.vv(Column.Type.Any, 3)
                        )), result.get(1));
        //@formatter:on
    }

    @Test
    void test_unpivot_empty_object()
    {
        assertEquals(List.of(), run("{}", unpivot("entries")));
        assertEquals(List.of(), run("{ \"rows\": {} }", new Option(OpenJsonFunction.JSONPATH.getName(), e("'/rows'")), unpivot("values")));
    }

    @Test
    void test_unpivot_pointer_with_batch_boundary_nested_values_and_siblings()
    {
        List<TupleVector> result = run(
                "{ \"before\": { \"x\": 1 }, \"o\": { \"k1\": { \"a\": [1, { \"n\": 2 }] }, \"k2\": null, \"k3\": { \"a\": { \"b\": [] } } }, \"after\": { \"y\": { \"a\": 9 } } }",
                new Option(OpenJsonFunction.JSONPATH.getName(), e("'/o'")), unpivot("keyvalue"), new Option(IExecutionContext.BATCH_SIZE, intLit(1)));

        //@formatter:off
        assertEquals(3, result.size());
        Schema schema = Schema.of(Column.of("Key", Column.Type.Any), Column.of("Value", Column.Type.Any));
        VectorTestUtils.assertTupleVectorsEquals(TupleVector.of(schema, List.of(
                VectorTestUtils.vv(Column.Type.Any, "k1"),
                VectorTestUtils.vv(Column.Type.Any, Map.of("a", List.of(1, Map.of("n", 2)))))), result.get(0));
        VectorTestUtils.assertTupleVectorsEquals(TupleVector.of(schema, List.of(
                VectorTestUtils.vv(Column.Type.Any, "k2"),
                VectorTestUtils.vv(Column.Type.Any, (Object) null))), result.get(1));
        VectorTestUtils.assertTupleVectorsEquals(TupleVector.of(schema, List.of(
                VectorTestUtils.vv(Column.Type.Any, "k3"),
                VectorTestUtils.vv(Column.Type.Any, Map.of("a", Map.of("b", List.of()))))), result.get(2));
        //@formatter:on
    }

    @Test
    void test_unpivot_array_index_continues_across_batches()
    {
        List<TupleVector> result = run("[{ \"a\": 1 }, { \"a\": 2 }, { \"a\": 3 }]", unpivot("entries"), new Option(IExecutionContext.BATCH_SIZE, intLit(2)));

        //@formatter:off
        assertEquals(2, result.size());
        Schema schema = Schema.of(Column.of("Key", Column.Type.Any), Column.of("a", Column.Type.Any));
        VectorTestUtils.assertTupleVectorsEquals(TupleVector.of(schema, List.of(
                VectorTestUtils.vv(Column.Type.Any, 0, 1),
                VectorTestUtils.vv(Column.Type.Any, 1, 2))), result.get(0));
        VectorTestUtils.assertTupleVectorsEquals(TupleVector.of(schema, List.of(
                VectorTestUtils.vv(Column.Type.Any, 2),
                VectorTestUtils.vv(Column.Type.Any, 3))), result.get(1));
        //@formatter:on
    }

    @Test
    void test_unpivot_only_first_root_value()
    {
        // Without unpivot every root value is a row
        assertEquals(2, run("{ \"a\": 1 } { \"a\": 2 }").stream()
                .mapToInt(TupleVector::getRowCount)
                .sum());

        List<TupleVector> result = run("{ \"a\": 1 } { \"a\": 2 }", unpivot("keyvalue"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("Value", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "a"),
                        VectorTestUtils.vv(Column.Type.Any, 1)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_key_collision_ignores_case()
    {
        List<TupleVector> result = run("{ \"k1\": { \"KEY\": 1, \"a\": 2 } }", unpivot("entries"));

        //@formatter:off
        assertEquals(1, result.size());
        VectorTestUtils.assertTupleVectorsEquals(
                TupleVector.of(Schema.of(Column.of("Key", Column.Type.Any), Column.of("a", Column.Type.Any)), List.of(
                        VectorTestUtils.vv(Column.Type.Any, "k1"),
                        VectorTestUtils.vv(Column.Type.Any, 2)
                        )), result.get(0));
        //@formatter:on
    }

    @Test
    void test_unpivot_invalid_options()
    {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> run("{}", unpivot("rows")));
        assertTrue(e.getMessage()
                .contains("Valid values are: 'values', 'entries', 'keyvalue'"), e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> run("{}", new Option(OpenJsonFunction.UNPIVOTKEY.getName(), e("'k'"))));
        assertTrue(e.getMessage()
                .contains("requires option unpivot"), e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> run("{}", unpivot("values"), new Option(OpenJsonFunction.UNPIVOTKEY.getName(), e("'k'"))));
        assertTrue(e.getMessage()
                .contains("requires option unpivot"), e.getMessage());

        e = assertThrows(IllegalArgumentException.class, () -> run("{}", unpivot("keyvalue"), new Option(OpenJsonFunction.UNPIVOTKEY.getName(), e("'value'"))));
        assertTrue(e.getMessage()
                .contains("collides with the Value column"), e.getMessage());

        // Options are validated for null input too
        e = assertThrows(IllegalArgumentException.class, () -> f.execute(context, "", asList(e("null")), new FunctionData(0, List.of(unpivot("rows")))));
        assertTrue(e.getMessage()
                .contains("Valid values are"), e.getMessage());
    }

    private Option unpivot(String style)
    {
        return new Option(OpenJsonFunction.UNPIVOT.getName(), e("'" + style + "'"));
    }

    private List<TupleVector> run(String json, Option... options)
    {
        TupleIterator it = f.execute(context, "", asList(e("'" + json.replace("'", "''") + "'")), new FunctionData(0, List.of(options)));
        List<TupleVector> result = new ArrayList<>();
        try
        {
            while (it.hasNext())
            {
                result.add(it.next());
            }
        }
        finally
        {
            it.close();
        }
        return result;
    }
}
