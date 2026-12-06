package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same convention
 * as {@link com.labuk.labukdb.core.execution.GcPauseStressHarness}. Closes
 * the allocation gap {@code docs/GC_PAUSE_MEASUREMENT.md} (#38) explicitly
 * named as "genuinely open": that harness only exercises execution-layer
 * operators (aggregate/join/dedup/window) on already-materialized Arrow
 * batches, never the Parquet decode path itself, which is what status-table
 * item #39 (vectorized/de-boxed decode) actually changes.
 *
 * The fixture mirrors #39's chosen scope deliberately -- a primitive-heavy
 * row (long id, nullable int32 score, UTF8 string label) plus one small
 * LIST&lt;FLOAT&gt; column, so both the new {@link DecodedPrimitiveColumn}
 * path and the unchanged {@link NestedTypeDecoder} lockstep path run on
 * every iteration, same as a real mixed-schema table would. A residual
 * predicate on {@code score} is applied on every read so {@code
 * DecodedPrimitiveColumn.predicateValue()}'s boxing is exercised too, not
 * just the null-free write path.
 *
 * Not part of {@code mvn test}. Run directly with {@code -Xlog:gc*} and the
 * desired {@code -XX:+Use...GC} flag on the command line -- see {@code
 * docs/GC_PAUSE_MEASUREMENT.md} for the exact invocations and numbers from
 * before/after this change (compared via {@code git stash}/checkout, same
 * protocol #40 used).
 */
public final class ParquetDecodeStressHarness {

    private static final int ROWS_PER_FILE = 20_000;

    private static final String SCHEMA_STRING = """
            message decode_stress {
              required int64 id;
              optional int32 score;
              required binary label (UTF8);
              optional group embedding (LIST) {
                repeated group list {
                  required float element;
                }
              }
            }
            """;

    public static void main(String[] args) throws Exception {
        long seconds = args.length > 0 ? Long.parseLong(args[0]) : 60;

        Path tempDir = Files.createTempDirectory("parquet-decode-stress");
        File file = writeFixtureFile(tempDir);

        Predicate predicate = Predicate.compare("score", ComparisonOp.GTE, 0L);
        Instant deadline = Instant.now().plus(Duration.ofSeconds(seconds));
        long iterations = 0;

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            while (Instant.now().isBefore(deadline)) {
                try (VectorSchemaRoot root = new ParquetToArrowReader()
                        .read(file, allocator, null, predicate, Map.of())) {
                    // result discarded -- the point is the garbage generated getting here.
                }
                iterations++;
            }
        }

        try (var entries = Files.list(tempDir)) {
            for (Path entry : entries.toList()) {
                Files.deleteIfExists(entry);
            }
        }
        Files.deleteIfExists(tempDir);

        System.out.printf("Completed %,d full iterations in %ds%n", iterations, seconds);
    }

    /** id(long), score(nullable int32, ~1 in 5 null), label(UTF8 string), embedding(LIST<FLOAT>, 3 elements). */
    private static File writeFixtureFile(Path dir) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA_STRING);
        File file = dir.resolve("decode_stress.parquet").toFile();

        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());

        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            for (int i = 0; i < ROWS_PER_FILE; i++) {
                Group row = factory.newGroup()
                        .append("id", (long) i)
                        .append("label", "label-" + (i % 200));
                if (i % 5 != 0) {
                    row.append("score", i % 100);
                }
                Group embGroup = row.addGroup("embedding");
                for (int e = 0; e < 3; e++) {
                    embGroup.addGroup("list").append("element", (float) ((i + e) % 10) / 10f);
                }
                writer.write(row);
            }
        }
        return file;
    }

    private ParquetDecodeStressHarness() {
    }
}
