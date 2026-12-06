package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for nested LIST type support — specifically the embedding vector
 * use case that lakehouse-gateway's hybrid search integration requires.
 *
 * A Delta table written by Spark ML typically stores embedding vectors as
 * {@code ARRAY<FLOAT>} or {@code ARRAY<DOUBLE>} columns. Without nested
 * type support, any attempt to read such a table would throw
 * {@code UnsupportedOperationException} at schema-mapping time.
 */
class NestedTypeDecoderTest {

    // parquet-mr 1.13.1 uses OriginalType enum — the schema parser
    // requires the older annotation syntax (LIST not List, no parentheses
    // around the inner group repetition). This is the 3-level LIST encoding
    // Spark actually writes for ARRAY<FLOAT> columns.
    private static final String SCHEMA_STRING = """
            message embedding_table {
              required binary id (UTF8);
              optional group embedding (LIST) {
                repeated group list {
                  optional float element;
                }
              }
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

    private File writeEmbeddingFile(Path dir) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA_STRING);
        File file = dir.resolve("embeddings.snappy.parquet").toFile();

        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            // Row 1: id="doc-1", embedding=[0.1, 0.2, 0.3]
            Group row1 = factory.newGroup().append("id", "doc-1");
            Group embGroup1 = row1.addGroup("embedding");
            Group listEntry;
            listEntry = embGroup1.addGroup("list");
            listEntry.append("element", 0.1f);
            listEntry = embGroup1.addGroup("list");
            listEntry.append("element", 0.2f);
            listEntry = embGroup1.addGroup("list");
            listEntry.append("element", 0.3f);
            writer.write(row1);

            // Row 2: id="doc-2", embedding=[0.4, 0.5, 0.6]
            Group row2 = factory.newGroup().append("id", "doc-2");
            Group embGroup2 = row2.addGroup("embedding");
            listEntry = embGroup2.addGroup("list");
            listEntry.append("element", 0.4f);
            listEntry = embGroup2.addGroup("list");
            listEntry.append("element", 0.5f);
            listEntry = embGroup2.addGroup("list");
            listEntry.append("element", 0.6f);
            writer.write(row2);
        }
        return file;
    }

    @Test
    void readsEmbeddingVectorColumn_asArrowListVector(@TempDir Path tempDir) throws Exception {
        File file = writeEmbeddingFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, null, null, Map.of())) {

            assertEquals(2, root.getRowCount());
            assertEquals(2, root.getSchema().getFields().size(),
                    "schema should contain id + embedding");

            ListVector embeddingVector = (ListVector) root.getVector("embedding");
            assertNotNull(embeddingVector);

            // Row 0: [0.1, 0.2, 0.3]
            List<?> row0 = (List<?>) embeddingVector.getObject(0);
            assertEquals(3, row0.size());
            assertEquals(0.1f, ((Number) row0.get(0)).floatValue(), 0.0001f);
            assertEquals(0.2f, ((Number) row0.get(1)).floatValue(), 0.0001f);
            assertEquals(0.3f, ((Number) row0.get(2)).floatValue(), 0.0001f);

            // Row 1: [0.4, 0.5, 0.6]
            List<?> row1 = (List<?>) embeddingVector.getObject(1);
            assertEquals(3, row1.size());
            assertEquals(0.4f, ((Number) row1.get(0)).floatValue(), 0.0001f);
        }
    }

    @Test
    void projectingEmbeddingColumnOnly_returnsJustEmbedding(@TempDir Path tempDir) throws Exception {
        File file = writeEmbeddingFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, List.of("embedding"), null, Map.of())) {

            assertEquals(2, root.getRowCount());
            assertEquals(1, root.getSchema().getFields().size(),
                    "only the embedding column should be present");
            assertNull(root.getVector("id"),
                    "unprojected columns must not appear in the output");
        }
    }

    @Test
    void mixedPrimitiveAndNestedColumns_bothDecodedCorrectly(@TempDir Path tempDir) throws Exception {
        File file = writeEmbeddingFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, List.of("id", "embedding"), null, Map.of())) {

            assertEquals(2, root.getRowCount());
            assertEquals(2, root.getSchema().getFields().size());
            assertNotNull(root.getVector("id"));
            assertNotNull(root.getVector("embedding"));
        }
    }

    /**
     * #39: the primitive column ({@code id}) decodes via {@code
     * DecodedPrimitiveColumn}/{@code ColumnReader} while the nested column
     * ({@code embedding}) still decodes via a {@code Group}-based {@code
     * RecordReader}, in lockstep over the same row group. A residual
     * predicate on the primitive column, with a nested column also in the
     * output, is the one combination that would surface a desync bug
     * between the two readers (the nested reader must still be advanced
     * for a row that fails the predicate, or every later row's nested
     * value would be read from the wrong position).
     */
    @Test
    void mixedPrimitiveAndNestedColumns_predicateOnPrimitiveColumn_nestedValuesStayAligned(
            @TempDir Path tempDir) throws Exception {
        File file = writeEmbeddingFile(tempDir);

        Predicate predicate = Predicate.compare("id", ComparisonOp.EQ, "doc-2");
        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, List.of("id", "embedding"), predicate, Map.of())) {

            assertEquals(1, root.getRowCount(), "only doc-2 should survive the predicate");
            VarCharVector ids = (VarCharVector) root.getVector("id");
            assertEquals("doc-2", new String(ids.get(0), StandardCharsets.UTF_8));

            ListVector embeddings = (ListVector) root.getVector("embedding");
            List<?> survivorEmbedding = embeddings.getObject(0);
            assertEquals(3, survivorEmbedding.size());
            assertEquals(0.4f, (Float) survivorEmbedding.get(0), 0.0001f,
                    "must be doc-2's own embedding [0.4,0.5,0.6], not doc-1's -- a reader-desync bug "
                            + "would read doc-1's leftover nested value here instead");
            assertEquals(0.5f, (Float) survivorEmbedding.get(1), 0.0001f);
            assertEquals(0.6f, (Float) survivorEmbedding.get(2), 0.0001f);
        }
    }

    // --- STRUCT: a hand-rolled fixture matching what Spark actually writes
    // for a column with no OriginalType annotation at all. ---

    private static final String STRUCT_SCHEMA_STRING = """
            message person_table {
              required binary id (UTF8);
              optional group person {
                optional binary name (UTF8);
                optional int32 age;
              }
            }
            """;

    private File writePersonFile(Path dir) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(STRUCT_SCHEMA_STRING);
        File file = dir.resolve("people.snappy.parquet").toFile();

        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            Group row1 = factory.newGroup().append("id", "row-1");
            Group person1 = row1.addGroup("person");
            person1.append("name", "Ada");
            person1.append("age", 30);
            writer.write(row1);

            // Row 2: the struct itself is present but its "age" field is null.
            Group row2 = factory.newGroup().append("id", "row-2");
            Group person2 = row2.addGroup("person");
            person2.append("name", "Grace");
            writer.write(row2);
        }
        return file;
    }

    @Test
    void readsStructColumn_asArrowStructVector(@TempDir Path tempDir) throws Exception {
        File file = writePersonFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, null, null, Map.of())) {

            assertEquals(2, root.getRowCount());
            org.apache.arrow.vector.complex.StructVector person =
                    (org.apache.arrow.vector.complex.StructVector) root.getVector("person");
            assertNotNull(person);

            Map<?, ?> row0 = (Map<?, ?>) person.getObject(0);
            assertEquals("Ada", row0.get("name").toString());
            assertEquals(30, ((Number) row0.get("age")).intValue());

            Map<?, ?> row1 = (Map<?, ?>) person.getObject(1);
            assertEquals("Grace", row1.get("name").toString());
            assertNull(row1.get("age"), "a null struct field must decode as null, not a default value");
        }
    }

    // --- MAP: the real 3-level "key_value"/"key"/"value" convention
    // confirmed (via javap on parquet-column-1.13.1.jar) to be what both
    // the legacy OriginalType.MAP annotation path and the modern
    // LogicalTypeAnnotation-based Types.map(...) builder produce. ---

    private static final String MAP_SCHEMA_STRING = """
            message attrs_table {
              required binary id (UTF8);
              optional group attrs (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional int32 value;
                }
              }
            }
            """;

    private File writeAttrsFile(Path dir) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(MAP_SCHEMA_STRING);
        File file = dir.resolve("attrs.snappy.parquet").toFile();

        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            Group row1 = factory.newGroup().append("id", "row-1");
            Group attrs1 = row1.addGroup("attrs");
            Group entry1 = attrs1.addGroup("key_value");
            entry1.append("key", "height");
            entry1.append("value", 180);
            Group entry2 = attrs1.addGroup("key_value");
            entry2.append("key", "weight");
            entry2.append("value", 75);
            writer.write(row1);
        }
        return file;
    }

    @Test
    void readsMapColumn_asArrowMapVector(@TempDir Path tempDir) throws Exception {
        File file = writeAttrsFile(tempDir);

        try (VectorSchemaRoot root = new ParquetToArrowReader()
                .read(file, allocator, null, null, Map.of())) {

            assertEquals(1, root.getRowCount());
            org.apache.arrow.vector.complex.MapVector attrs =
                    (org.apache.arrow.vector.complex.MapVector) root.getVector("attrs");
            assertNotNull(attrs);

            List<?> entries = (List<?>) attrs.getObject(0);
            assertEquals(2, entries.size());
            Map<?, ?> firstEntry = (Map<?, ?>) entries.get(0);
            assertEquals("height", firstEntry.get("key").toString());
            assertEquals(180, ((Number) firstEntry.get("value")).intValue());
        }
    }
}
