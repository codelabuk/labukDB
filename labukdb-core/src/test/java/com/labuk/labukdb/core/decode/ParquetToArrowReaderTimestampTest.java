package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #56: proves a genuine Parquet TIMESTAMP column (INT64 +
 * {@code TimestampLogicalTypeAnnotation}, at each of its three legal
 * precisions) decodes as a real Arrow timestamp, not a plain BIGINT --
 * against real, hand-built Parquet files (not this project's own writer),
 * same discipline {@link ParquetToArrowReaderDecimalTest} already
 * established for DECIMAL's multiple physical encodings.
 */
class ParquetToArrowReaderTimestampTest {

    private static final String SCHEMA_STRING = """
            message timestamps {
              optional int64 ts_millis (TIMESTAMP(MILLIS,true));
              optional int64 ts_micros (TIMESTAMP(MICROS,true));
              optional int64 ts_nanos (TIMESTAMP(NANOS,true));
              optional int32 other_col;
            }
            """;

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    // 2024-01-15T10:30:00.123Z, as raw values at each precision.
    private static final long EPOCH_MICROS_ROW0 = 1705314600123000L;

    private File writeFile(java.nio.file.Path dir) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA_STRING);
        File file = dir.resolve("timestamps.snappy.parquet").toFile();

        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            Group row0 = factory.newGroup();
            row0.append("ts_millis", EPOCH_MICROS_ROW0 / 1_000L);
            row0.append("ts_micros", EPOCH_MICROS_ROW0);
            row0.append("ts_nanos", EPOCH_MICROS_ROW0 * 1_000L);
            row0.append("other_col", 1);
            writer.write(row0);

            // Row 1: a later timestamp, so range-pruning has something to prune against.
            Group row1 = factory.newGroup();
            long laterMicros = EPOCH_MICROS_ROW0 + 86_400_000_000L; // +1 day
            row1.append("ts_millis", laterMicros / 1_000L);
            row1.append("ts_micros", laterMicros);
            row1.append("ts_nanos", laterMicros * 1_000L);
            row1.append("other_col", 2);
            writer.write(row1);
        }
        return file;
    }

    @Test
    void readsAllThreeTimestampPrecisions_asRealArrowTimestamps(@TempDir java.nio.file.Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader().read(file, allocator, null, null, Map.of())) {
            assertEquals(2, root.getRowCount());

            assertEquals(new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, null),
                    root.getVector("ts_millis").getField().getType(),
                    "must be a real Arrow Timestamp, not plain BIGINT");

            TimeStampMicroVector millis = (TimeStampMicroVector) root.getVector("ts_millis");
            TimeStampMicroVector micros = (TimeStampMicroVector) root.getVector("ts_micros");
            TimeStampMicroVector nanos = (TimeStampMicroVector) root.getVector("ts_nanos");

            assertEquals(EPOCH_MICROS_ROW0, millis.get(0), "fixture value is exact on a millisecond boundary, so the millis->micros widening loses nothing here");
            assertEquals(EPOCH_MICROS_ROW0, micros.get(0));
            assertEquals(EPOCH_MICROS_ROW0, nanos.get(0), "fixture has no sub-microsecond precision, so the nanos->micros truncation loses nothing here");

            // TimeStampMicroVector has no timezone, so Arrow's own getObject()
            // returns a LocalDateTime (always interpreted as UTC-wall-clock by
            // this codebase's convention), not an Instant -- asserting against
            // the raw epoch-micros value above is the type-stable check;
            // this confirms that value actually lines up with the right
            // wall-clock date/time too.
            assertEquals(java.time.LocalDateTime.parse("2024-01-15T10:30:00.123"), micros.getObject(0));
        }
    }

    @Test
    void residualFilter_onTimestampColumn_filtersCorrectly(@TempDir java.nio.file.Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        // Only row 1 (the later timestamp) should survive ts_micros > row0's value.
        Predicate predicate = Predicate.compare("ts_micros", ComparisonOp.GT, Instant.parse("2024-01-16T00:00:00Z"));
        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, List.of("ts_micros", "other_col"), predicate, Map.of())) {
            assertEquals(1, root.getRowCount(), "only row 1's later timestamp should satisfy the predicate");
            assertEquals(2, root.getVector("other_col").getObject(0));
        }
    }

    @Test
    void rowGroupStats_onTimestampColumn_pruneCorrectly(@TempDir java.nio.file.Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        try (ParquetFileReader fileReader = ParquetFileReader.open(
                HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.getAbsolutePath()), new Configuration()))) {
            List<BlockMetaData> blocks = fileReader.getFooter().getBlocks();

            Predicate farInFuture = Predicate.compare("ts_micros", ComparisonOp.GT, Instant.parse("2030-01-01T00:00:00Z"));
            boolean[] prunedMask = RowGroupPruner.pruneMask(blocks, farInFuture);
            assertFalse(prunedMask[0], "stats max (2024-01-16) can't satisfy > 2030 -- must be pruned");

            Predicate withinRange = Predicate.compare("ts_micros", ComparisonOp.GT, Instant.parse("2020-01-01T00:00:00Z"));
            boolean[] keptMask = RowGroupPruner.pruneMask(blocks, withinRange);
            assertTrue(keptMask[0], "stats max (2024-01-16) could satisfy > 2020 -- must be kept");
        }
    }
}
