package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #57: proves the read-side half of DATE and plain
 * (non-UTF8) BINARY support against real, hand-built Parquet files (not
 * this project's own writer) -- same discipline {@link
 * ParquetToArrowReaderDecimalTest}/{@link ParquetToArrowReaderTimestampTest}
 * already established. Also regression-checks that a legacy {@code
 * (UTF8)}-annotated string column (as opposed to the modern {@code
 * (STRING)} annotation {@link com.labuk.labukdb.core.encode.ArrowToParquetWriter}
 * itself writes) still decodes as text, not raw binary -- confirmed via
 * {@code MessageTypeParser} that both annotation spellings normalize to
 * the same {@code StringLogicalTypeAnnotation} this fix's disambiguation
 * relies on.
 */
class ParquetToArrowReaderDateAndBinaryTest {

    private static final String SCHEMA_STRING = """
            message dates_and_binary {
              optional int32 d (DATE);
              optional binary raw_bytes;
              optional binary legacy_str (UTF8);
              optional int32 other_col;
            }
            """;

    private static final byte[] NOT_VALID_UTF8 = new byte[] {(byte) 0xFF, (byte) 0xFE, 0x00, 0x01, (byte) 0x80};

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    private File writeFile(Path dir) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA_STRING);
        File file = dir.resolve("dates_and_binary.snappy.parquet").toFile();

        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            Group row0 = factory.newGroup();
            row0.append("d", 19723); // 2024-01-15
            row0.append("raw_bytes", Binary.fromConstantByteArray(NOT_VALID_UTF8));
            row0.append("legacy_str", "hello");
            row0.append("other_col", 1);
            writer.write(row0);

            Group row1 = factory.newGroup();
            row1.append("d", 20089); // 2025-01-15, later -- gives pruning something to prune against
            row1.append("raw_bytes", Binary.fromConstantByteArray(new byte[] {0x01, 0x02, 0x03}));
            row1.append("legacy_str", "world");
            row1.append("other_col", 2);
            writer.write(row1);
        }
        return file;
    }

    @Test
    void readsDateColumn_asRealArrowDate(@TempDir Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader().read(file, allocator, null, null, Map.of())) {
            assertEquals(2, root.getRowCount());
            assertEquals(new ArrowType.Date(DateUnit.DAY), root.getVector("d").getField().getType(),
                    "must be a real Arrow Date, not plain INT32");

            DateDayVector dateVector = (DateDayVector) root.getVector("d");
            assertEquals(19723, dateVector.get(0));
            assertEquals(20089, dateVector.get(1));
        }
    }

    @Test
    void readsPlainBinaryColumn_withoutUtf8Decoding(@TempDir Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader().read(file, allocator, null, null, Map.of())) {
            assertEquals(ArrowType.Binary.INSTANCE, root.getVector("raw_bytes").getField().getType(),
                    "must be real Arrow Binary, not Utf8 -- a non-UTF8 byte sequence would be corrupted by a string decode");

            VarBinaryVector rawVector = (VarBinaryVector) root.getVector("raw_bytes");
            assertArrayEquals(NOT_VALID_UTF8, rawVector.get(0));
        }
    }

    @Test
    void readsLegacyUtf8AnnotatedColumn_stillAsText(@TempDir Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader().read(file, allocator, null, null, Map.of())) {
            assertEquals(ArrowType.Utf8.INSTANCE, root.getVector("legacy_str").getField().getType(),
                    "legacy (UTF8) annotation must still decode as text, not regress to raw Binary");

            VarCharVector strVector = (VarCharVector) root.getVector("legacy_str");
            assertEquals("hello", new String(strVector.get(0), java.nio.charset.StandardCharsets.UTF_8));
            assertEquals("world", new String(strVector.get(1), java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    /**
     * There's no raw-binary literal syntax in this project's SQL layer, so
     * a predicate against this column exercises the same lossy-but-safe
     * UTF-8 "decode" (Java's lenient decoder, never throws on invalid
     * sequences) comparison it always got, even before this fix -- see
     * {@code DecodedPrimitiveColumn.predicateValue()}'s own comment for why
     * that's the deliberate choice over trying to "fail open," which would
     * require returning null and get misread as a genuine SQL NULL by
     * {@code PredicateMatcher} (every row would then incorrectly fail to
     * match, worse than a merely-imprecise comparison). This just proves
     * it doesn't crash on bytes that aren't valid UTF-8.
     */
    @Test
    void residualFilter_onPlainBinaryColumn_doesNotCrashOnInvalidUtf8Bytes(@TempDir Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        Predicate predicate = Predicate.compare("raw_bytes", ComparisonOp.EQ, "anything");
        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, List.of("raw_bytes", "other_col"), predicate, Map.of())) {
            assertEquals(0, root.getRowCount(), "neither row's bytes lossy-decode to exactly 'anything'");
        }
    }

    @Test
    void rowGroupStats_onPlainBinaryColumn_doNotCrashOnInvalidUtf8Bytes(@TempDir Path tempDir) throws Exception {
        File file = writeFile(tempDir);

        try (ParquetFileReader fileReader = ParquetFileReader.open(
                HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.getAbsolutePath()), new Configuration()))) {
            List<BlockMetaData> blocks = fileReader.getFooter().getBlocks();

            Predicate predicate = Predicate.compare("raw_bytes", ComparisonOp.EQ, "anything");
            assertDoesNotThrow(() -> RowGroupPruner.pruneMask(blocks, predicate));
        }
    }
}
