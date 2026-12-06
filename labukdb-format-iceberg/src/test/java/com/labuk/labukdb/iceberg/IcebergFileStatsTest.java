package com.labuk.labukdb.iceberg;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit-level proof of {@link IcebergFileStats}'s two halves in isolation
 * from any real table/commit — {@link IcebergTableFormatTest}/{@link
 * IcebergFileStatsPruningRealWriteIntegrationTest} prove the same logic
 * end to end through a real write+read.
 */
class IcebergFileStatsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final org.apache.iceberg.Schema ICEBERG_SCHEMA = new org.apache.iceberg.Schema(
            Types.NestedField.optional(1, "i32", Types.IntegerType.get()),
            Types.NestedField.optional(2, "i64", Types.LongType.get()),
            Types.NestedField.optional(3, "f32", Types.FloatType.get()),
            Types.NestedField.optional(4, "f64", Types.DoubleType.get()),
            Types.NestedField.optional(5, "flag", Types.BooleanType.get()),
            Types.NestedField.optional(6, "name", Types.StringType.get()),
            Types.NestedField.optional(7, "ts", Types.TimestampType.withZone()));

    private static final Schema ARROW_SCHEMA = new Schema(List.of(
            new Field("i32", FieldType.nullable(new ArrowType.Int(32, true)), null),
            new Field("i64", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("f32", FieldType.nullable(new ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE)), null),
            new Field("f64", FieldType.nullable(new ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), null),
            new Field("flag", FieldType.nullable(ArrowType.Bool.INSTANCE), null),
            new Field("name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
            new Field("ts", FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)), null)));

    @Test
    void computeMetrics_thenToStatsJson_roundTripsEveryCoveredType() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(ARROW_SCHEMA, allocator)) {
            batch.allocateNew();
            ((IntVector) batch.getVector("i32")).setSafe(0, 10);
            ((IntVector) batch.getVector("i32")).setSafe(1, 20);
            ((BigIntVector) batch.getVector("i64")).setSafe(0, 100L);
            ((BigIntVector) batch.getVector("i64")).setSafe(1, 200L);
            ((Float4Vector) batch.getVector("f32")).setSafe(0, 1.5f);
            ((Float4Vector) batch.getVector("f32")).setSafe(1, 2.5f);
            ((Float8Vector) batch.getVector("f64")).setSafe(0, 1.25);
            ((Float8Vector) batch.getVector("f64")).setSafe(1, 2.25);
            ((BitVector) batch.getVector("flag")).setSafe(0, 0);
            ((BitVector) batch.getVector("flag")).setSafe(1, 1);
            ((VarCharVector) batch.getVector("name")).setSafe(0, "alpha".getBytes(StandardCharsets.UTF_8));
            ((VarCharVector) batch.getVector("name")).setSafe(1, "beta".getBytes(StandardCharsets.UTF_8));
            ((TimeStampMicroVector) batch.getVector("ts")).setSafe(0, 1_700_000_000_000_000L);
            ((TimeStampMicroVector) batch.getVector("ts")).setSafe(1, 1_700_000_100_000_000L);
            batch.setRowCount(2);

            Metrics metrics = IcebergFileStats.computeMetrics(batch, ICEBERG_SCHEMA);
            assertEquals(2L, metrics.recordCount());

            DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
                    .withPath("/tmp/fake.parquet")
                    .withFileSizeInBytes(123)
                    .withMetrics(metrics)
                    .build();

            String json = IcebergFileStats.toStatsJson(file, ICEBERG_SCHEMA);
            JsonNode node = MAPPER.readTree(json);

            assertEquals(2, node.get("numRecords").asLong());
            assertEquals(10, node.get("minValues").get("i32").asInt());
            assertEquals(20, node.get("maxValues").get("i32").asInt());
            assertEquals(100L, node.get("minValues").get("i64").asLong());
            assertEquals(200L, node.get("maxValues").get("i64").asLong());
            assertEquals(1.5, node.get("minValues").get("f32").asDouble(), 0.0001);
            assertEquals(2.5, node.get("maxValues").get("f32").asDouble(), 0.0001);
            assertEquals(1.25, node.get("minValues").get("f64").asDouble());
            assertEquals(2.25, node.get("maxValues").get("f64").asDouble());
            assertFalse(node.get("minValues").get("flag").asBoolean());
            assertTrue(node.get("maxValues").get("flag").asBoolean());
            assertEquals("alpha", node.get("minValues").get("name").asText());
            assertEquals("beta", node.get("maxValues").get("name").asText());
            // ISO-8601 string, matching core.encode.FileStatsCollector's own convention -- not a raw epoch-micros long.
            assertEquals("2023-11-14T22:13:20Z", node.get("minValues").get("ts").asText());
            assertEquals("2023-11-14T22:15:00Z", node.get("maxValues").get("ts").asText());
            for (String col : new String[] {"i32", "i64", "f32", "f64", "flag", "name", "ts"}) {
                assertEquals(0, node.get("nullCount").get(col).asLong(), "no nulls in this batch for " + col);
            }
        }
    }

    @Test
    void computeMetrics_allNullColumn_noMinMaxButNullCountReflectsIt() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(ARROW_SCHEMA, allocator)) {
            batch.allocateNew();
            batch.setRowCount(2); // every vector left entirely null

            Metrics metrics = IcebergFileStats.computeMetrics(batch, ICEBERG_SCHEMA);
            DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
                    .withPath("/tmp/fake2.parquet")
                    .withFileSizeInBytes(1)
                    .withMetrics(metrics)
                    .build();

            String json = IcebergFileStats.toStatsJson(file, ICEBERG_SCHEMA);
            JsonNode node = MAPPER.readTree(json);

            assertTrue(node.get("minValues").isEmpty(), "no column has any non-null value to bound");
            assertTrue(node.get("maxValues").isEmpty());
            assertEquals(2, node.get("nullCount").get("i32").asLong());
        }
    }

    @Test
    void toStatsJson_dataFileWithNoMetricsAtAll_decodesToEmptySectionsNotNpe() {
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/tmp/no-metrics.parquet")
                .withFileSizeInBytes(1)
                .withRecordCount(7)
                .build();

        String json = IcebergFileStats.toStatsJson(file, ICEBERG_SCHEMA);

        assertTrue(json.contains("\"numRecords\":7"));
        assertTrue(json.contains("\"minValues\":{}"));
        assertTrue(json.contains("\"maxValues\":{}"));
        assertTrue(json.contains("\"nullCount\":{}"));
    }
}
