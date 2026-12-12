package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@link AggregateOperator#aggregateWithGroupingSets} -- GROUPING SETS/
 * CUBE/ROLLUP's execution side (status-table #49). Exercises the real
 * multi-pass-aggregate-then-widen-then-concatenate machinery directly,
 * with hand-built {@code groupingSets} lists (the exact shape {@code
 * SqlQueryTranslator}'s {@code cubeOf}/{@code rollupOf} expansion would
 * also produce) -- {@code SqlQueryTranslatorTest} covers that expansion
 * itself separately.
 */
class AggregateOperatorGroupingSetsTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, String[] regions, String[] services, long[] amounts) {
        Field regionField = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field serviceField = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(regionField, serviceField, amountField)), allocator);
        root.allocateNew();
        VarCharVector rv = (VarCharVector) root.getVector("region");
        VarCharVector sv = (VarCharVector) root.getVector("service");
        BigIntVector av = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < regions.length; i++) {
            if (regions[i] == null) {
                rv.setNull(i);
            } else {
                rv.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
            }
            sv.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            av.setSafe(i, amounts[i]);
        }
        root.setRowCount(regions.length);
        return root;
    }

    /** Same convention {@code AggregateOperatorTest}'s own {@code rowAsMap} already uses: a VARCHAR cell comes back as Arrow's {@code Text}, stringified via {@code toString()} at the call site, not here. */
    private Map<String, Object> rowAsMap(VectorSchemaRoot result, int row) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (var vector : result.getFieldVectors()) {
            map.put(vector.getField().getName(), vector.isNull(row) ? null : vector.getObject(row));
        }
        return map;
    }

    private static String str(Object value) {
        return value == null ? null : value.toString();
    }

    @Test
    void explicitGroupingSets_producesOneSubResultPerSet_includingGrandTotal() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator,
                     new String[] {"us", "us", "eu", "eu"},
                     new String[] {"auth", "gateway", "auth", "gateway"},
                     new long[] {10, 20, 30, 40})) {

            List<List<String>> groupingSets = List.of(List.of("region", "service"), List.of("region"), List.of());
            try (VectorSchemaRoot result = new AggregateOperator().aggregateWithGroupingSets(
                    List.of(batch), List.of("region", "service"), groupingSets,
                    List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                    List.of(), allocator)) {

                // 4 rows for (region,service), 2 rows for (region), 1 grand-total row.
                assertEquals(7, result.getRowCount());

                double grandTotal = 0;
                double usTotal = 0, euTotal = 0;
                int grandTotalRows = 0;
                for (int i = 0; i < result.getRowCount(); i++) {
                    Map<String, Object> row = rowAsMap(result, i);
                    if (row.get("region") == null && row.get("service") == null) {
                        grandTotal = (Double) row.get("total");
                        grandTotalRows++;
                    } else if (row.get("region") != null && row.get("service") == null) {
                        if ("us".equals(str(row.get("region")))) usTotal = (Double) row.get("total");
                        if ("eu".equals(str(row.get("region")))) euTotal = (Double) row.get("total");
                    }
                }
                assertEquals(1, grandTotalRows, "exactly one grand-total row, from the () grouping set");
                assertEquals(100.0, grandTotal);
                assertEquals(30.0, usTotal);
                assertEquals(70.0, euTotal);
            }
        }
    }

    @Test
    void cubeShapedGroupingSets_everySubsetOfTwoColumns_widensOmittedColumnsToNull() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator,
                     new String[] {"us", "eu"}, new String[] {"auth", "auth"}, new long[] {10, 20})) {

            // Same shape SqlQueryTranslator's cubeOf(List.of("region","service")) would produce.
            List<List<String>> cube = List.of(
                    List.of("region", "service"), List.of("region"), List.of("service"), List.of());
            try (VectorSchemaRoot result = new AggregateOperator().aggregateWithGroupingSets(
                    List.of(batch), List.of("region", "service"), cube,
                    List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                    List.of(), allocator)) {

                // 2 + 2 + 1 + 1 = 6 rows across the 4 subsets.
                assertEquals(6, result.getRowCount());

                int bothNullRows = 0, regionOnlyRows = 0, serviceOnlyRows = 0, neitherNullRows = 0;
                for (int i = 0; i < result.getRowCount(); i++) {
                    Map<String, Object> row = rowAsMap(result, i);
                    boolean regionNull = row.get("region") == null;
                    boolean serviceNull = row.get("service") == null;
                    if (regionNull && serviceNull) bothNullRows++;
                    else if (regionNull) serviceOnlyRows++;
                    else if (serviceNull) regionOnlyRows++;
                    else neitherNullRows++;
                }
                assertEquals(1, bothNullRows, "the () grand-total set");
                assertEquals(1, serviceOnlyRows, "the (service) set -- region widened to NULL");
                assertEquals(2, regionOnlyRows, "the (region) set -- service widened to NULL, one row per region");
                assertEquals(2, neitherNullRows, "the (region,service) set -- both present");
            }
        }
    }

    @Test
    void rollupShapedGroupingSets_hierarchicalPrefixes() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator,
                     new String[] {"us", "us", "eu"}, new String[] {"auth", "gateway", "auth"}, new long[] {1, 2, 3})) {

            // Same shape SqlQueryTranslator's rollupOf(List.of("region","service")) would produce.
            List<List<String>> rollup = List.of(List.of("region", "service"), List.of("region"), List.of());
            try (VectorSchemaRoot result = new AggregateOperator().aggregateWithGroupingSets(
                    List.of(batch), List.of("region", "service"), rollup,
                    List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                    List.of(), allocator)) {

                // (region,service): 3 distinct combos. (region): 2 regions. (): 1 grand total.
                assertEquals(6, result.getRowCount());
            }
        }
    }

    @Test
    void groupingFunction_distinguishesSuperAggregateNullFromRealDataNull() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator,
                     new String[] {"us", null}, new String[] {"auth", "auth"}, new long[] {10, 99})) {

            List<List<String>> groupingSets = List.of(List.of("region"), List.of());
            try (VectorSchemaRoot result = new AggregateOperator().aggregateWithGroupingSets(
                    List.of(batch), List.of("region"), groupingSets,
                    List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                    List.of(new GroupingSpec(List.of("region"), "grp")), allocator)) {

                assertEquals(3, result.getRowCount(), "'us' row + real-NULL-region row + grand-total row");

                boolean sawRealNullRegion = false, sawSuperAggregateNull = false;
                for (int i = 0; i < result.getRowCount(); i++) {
                    Map<String, Object> row = rowAsMap(result, i);
                    if (row.get("region") == null) {
                        int grp = ((Number) row.get("grp")).intValue();
                        if (grp == 0) {
                            sawRealNullRegion = true; // region really is NULL in the source data
                        } else if (grp == 1) {
                            sawSuperAggregateNull = true; // the () grand-total row -- region was summarized away
                        }
                    } else {
                        assertEquals(0, ((Number) row.get("grp")).intValue(), "'us' is present in its own grouping set");
                    }
                }
                assertTrue(sawRealNullRegion, "GROUPING(region)=0 for the row where region is genuinely NULL in the data");
                assertTrue(sawSuperAggregateNull, "GROUPING(region)=1 for the grand-total row, where region was omitted from the grouping set");
            }
        }
    }

    @Test
    void groupingIdFunction_combinesMultipleColumnsIntoOneBitmask() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator,
                     new String[] {"us"}, new String[] {"auth"}, new long[] {10})) {

            List<List<String>> cube = List.of(
                    List.of("region", "service"), List.of("region"), List.of("service"), List.of());
            try (VectorSchemaRoot result = new AggregateOperator().aggregateWithGroupingSets(
                    List.of(batch), List.of("region", "service"), cube,
                    List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                    List.of(new GroupingSpec(List.of("region", "service"), "gid")), allocator)) {

                assertEquals(4, result.getRowCount());
                Map<String, Integer> gidBySetShape = new LinkedHashMap<>();
                for (int i = 0; i < result.getRowCount(); i++) {
                    Map<String, Object> row = rowAsMap(result, i);
                    String shape = (row.get("region") != null ? "R" : "-") + (row.get("service") != null ? "S" : "-");
                    gidBySetShape.put(shape, ((Number) row.get("gid")).intValue());
                }
                assertEquals(0, gidBySetShape.get("RS"), "both present -> 0b00");
                assertEquals(1, gidBySetShape.get("R-"), "service omitted -> 0b01");
                assertEquals(2, gidBySetShape.get("-S"), "region omitted -> 0b10");
                assertEquals(3, gidBySetShape.get("--"), "both omitted -> 0b11");
            }
        }
    }

    @Test
    void groupingFunctionOutput_isIntVector() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator, new String[] {"us"}, new String[] {"auth"}, new long[] {10})) {

            List<List<String>> groupingSets = List.of(List.of("region"), List.of());
            try (VectorSchemaRoot result = new AggregateOperator().aggregateWithGroupingSets(
                    List.of(batch), List.of("region"), groupingSets,
                    List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                    List.of(new GroupingSpec(List.of("region"), "grp")), allocator)) {
                assertInstanceOf(IntVector.class, result.getVector("grp"));
            }
        }
    }
}
