package com.labuk.labukdb.core.decode;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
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

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same convention
 * as {@code ParallelDecodeStressHarness}/{@code OperatorParallelismStressHarness}.
 * Status-table item #47's whole value proposition rests on one claim: a
 * repeated identical read, served from {@link DecodedBatchCache} as a
 * plain Arrow-buffer copy, is materially cheaper than redoing the full
 * decode (open file, parse footer, prune row groups, decompress pages,
 * evaluate the predicate per row). That claim gets checked here against
 * the real production code, not assumed.
 *
 * Run directly, e.g.:
 * {@code mvn -pl labukdb-core test-compile exec:java -Dexec.mainClass=com.labuk.labukdb.core.decode.DecodedBatchCacheStressHarness -Dexec.classpathScope=test}
 */
public final class DecodedBatchCacheStressHarness {

    private static final int ROW_COUNT = 200_000;
    private static final int ITERATIONS = 20;

    public static void main(String[] args) throws Exception {
        File tempDir = Files.createTempDirectory("decoded-batch-cache-harness").toFile();
        File file = new File(tempDir, "sample.parquet");
        writeSampleFile(file);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            ParquetToArrowReader reader = new ParquetToArrowReader();

            // First read populates the cache -- not timed, same as every
            // other harness in this project excludes JIT/first-touch cost
            // from its measured region where that's not the thing being
            // measured.
            reader.read(file, allocator, null, null).close();
            DecodedBatchCache.get().clear();

            long coldTotalNanos = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                DecodedBatchCache.get().clear(); // force a real decode every time
                long start = System.nanoTime();
                reader.read(file, allocator, null, null).close();
                coldTotalNanos += System.nanoTime() - start;
            }

            reader.read(file, allocator, null, null).close(); // warm the cache once, outside the timed loop
            long warmTotalNanos = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                long start = System.nanoTime();
                reader.read(file, allocator, null, null).close();
                warmTotalNanos += System.nanoTime() - start;
            }

            double coldMs = coldTotalNanos / 1_000_000.0 / ITERATIONS;
            double warmMs = warmTotalNanos / 1_000_000.0 / ITERATIONS;
            System.out.printf("ParquetToArrowReader.read (%d rows, repeated identical query): " +
                            "cold (real decode) %.2f ms/call, warm (cache hit) %.2f ms/call, speedup %.2fx%n",
                    ROW_COUNT, coldMs, warmMs, coldMs / warmMs);
        } finally {
            DecodedBatchCache.get().clear();
            file.delete();
            tempDir.delete();
        }
    }

    private static void writeSampleFile(File file) throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(
                "message test { required int64 amount; required binary label (UTF8); }");
        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(file.getAbsolutePath());
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(hadoopPath)
                .withConf(conf)
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (long i = 0; i < ROW_COUNT; i++) {
                writer.write(factory.newGroup()
                        .append("amount", i)
                        .append("label", i % 2 == 0 ? "even" : "odd"));
            }
        }
    }
}
