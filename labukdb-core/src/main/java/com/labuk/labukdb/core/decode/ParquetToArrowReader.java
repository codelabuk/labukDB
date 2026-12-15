package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.planner.PredicateColumns;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Layer 3's entry point. Given one Parquet file (already selected by Layer
 * 2's file-level pruning), a column projection, a residual predicate, and
 * (optionally) that file's Hive-style partition values, this:
 *
 * <ol>
 *   <li>Opens the file and reads its footer (schema + row-group metadata).</li>
 *   <li>Prunes row groups via {@link RowGroupPruner} using footer stats.</li>
 *   <li>For each surviving row group, decodes rows and immediately checks
 *       {@link PredicateMatcher} - a row that fails is never copied into
 *       an Arrow vector.</li>
 *   <li>Fills in any requested partition columns as a constant per file
 *       (see {@link PartitionValueAppender}).</li>
 * </ol>
 *
 * <b>Primitive columns decode without ever building a Parquet {@code
 * Group}</b> - straight off parquet-mr's {@link ColumnReader} into Arrow
 * vectors via {@link DecodedPrimitiveColumn}, avoiding the box/unbox round
 * trip {@code Group}'s internal {@code List<Object>} storage used to cost
 * per cell. Nested (LIST/MAP/STRUCT) columns still decode via a {@code
 * Group}-based {@link RecordReader}, scoped to just the nested columns and
 * run in lockstep (same row index) with the primitive {@link ColumnReader}s
 * over the same row group's {@link PageReadStore} - see
 * {@code docs/GC_PAUSE_MEASUREMENT.md}'s #39 follow-up for why.
 *
 * <b>Storage-agnostic as of this version</b> - every method takes an
 * {@link InputFile} internally (parquet-mr's own storage abstraction,
 * already implemented for local and Hadoop/S3/MinIO/ADLS via
 * {@link ParquetInputFiles}). The original {@code File}-based methods are
 * kept, unchanged in behavior, as thin wrappers - nothing that already
 * calls this class needs to change.
 *
 * <b>Important precondition:</b> {@code residualPredicate} must not
 * reference a partition column by the time it reaches this class - see
 * {@code PartitionValueSubstituter}, called by whoever builds a per-file
 * scan, for why.
 */
public final class ParquetToArrowReader {

    private final ParquetFooterCache footerCache = new ParquetFooterCache();

    // --- File-based methods: unchanged behavior, now thin wrappers ---

    public Schema readSchema(File parquetFile, List<String> projectedColumns) throws IOException {
        return readSchema(parquetFile, projectedColumns, Map.of());
    }

    public Schema readSchema(File parquetFile, List<String> projectedColumns,
                              Map<String, String> partitionValues) throws IOException {
        // Deliberately NOT delegating to the InputFile overload below — that
        // one doesn't use ParquetFooterCache (no cache key concept for a
        // generic remote InputFile yet), and this is the one path where the
        // cache is actually proven and tested (ParquetFooterCacheTest).
        // Losing that here would be a real, silent performance regression
        // for the local case GetFlightInfo calls on every single query.
        MessageType fullSchema = footerCache.schemaOf(parquetFile);
        List<String> columns = resolveColumns(projectedColumns, fullSchema, partitionValues.keySet());
        return ArrowSchemaMapper.toArrowSchema(fullSchema, columns, partitionValues.keySet());
    }

    public VectorSchemaRoot read(File parquetFile, BufferAllocator allocator,
                                  List<String> projectedColumns, Predicate residualPredicate) throws IOException {
        return read(parquetFile, allocator, projectedColumns, residualPredicate, Map.of());
    }

    public VectorSchemaRoot read(File parquetFile, BufferAllocator allocator, List<String> projectedColumns,
                                  Predicate residualPredicate, Map<String, String> partitionValues) throws IOException {
        // Status-table item #47: every local read funnels through here
        // (directly, or via the TableLocation overload's local branch
        // below), so this is the one place that needs wrapping to cover
        // both -- see DecodedBatchCache's own javadoc for why a cache hit
        // returns a copy rather than the cached instance itself.
        DecodedBatchCache.CacheKey key = DecodedBatchCache.CacheKey.of(
                parquetFile.getAbsolutePath(), projectedColumns, residualPredicate, partitionValues);
        return DecodedBatchCache.get().getOrDecode(key, allocator, () ->
                read(ParquetInputFiles.local(parquetFile), allocator, projectedColumns, residualPredicate, partitionValues));
    }

    // --- TableLocation-based: dispatches local vs. remote, the entry point LabukDbFlightProducer uses ---

    /**
     * Dispatches on the location - a local path uses the cached
     * {@code File} path (keeping {@link ParquetFooterCache}'s benefit), a
     * remote URI builds a Hadoop-backed {@code InputFile}. This is what
     * makes an end-to-end remote (S3/MinIO/ADLS) query actually work,
     * rather than only the log layer being remote-capable.
     */
    public Schema readSchema(TableLocation dataFile, List<String> projectedColumns,
                              Map<String, String> partitionValues) throws IOException {
        if (dataFile.isRemote()) {
            return readSchema(ParquetInputFiles.remote(dataFile.hadoopPath(), dataFile.hadoopConf()),
                    projectedColumns, partitionValues);
        }
        return readSchema(dataFile.localPath().toFile(), projectedColumns, partitionValues);
    }

    public VectorSchemaRoot read(TableLocation dataFile, BufferAllocator allocator, List<String> projectedColumns,
                                  Predicate residualPredicate, Map<String, String> partitionValues) throws IOException {
        if (dataFile.isRemote()) {
            // Same cache, same reasoning as the local File overload above --
            // raw() is this location's own stable identity, same rule
            // TableCache.key's remote branch already uses.
            DecodedBatchCache.CacheKey key = DecodedBatchCache.CacheKey.of(
                    dataFile.raw(), projectedColumns, residualPredicate, partitionValues);
            return DecodedBatchCache.get().getOrDecode(key, allocator, () ->
                    read(ParquetInputFiles.remote(dataFile.hadoopPath(), dataFile.hadoopConf()),
                            allocator, projectedColumns, residualPredicate, partitionValues));
        }
        return read(dataFile.localPath().toFile(), allocator, projectedColumns, residualPredicate, partitionValues);
    }

    // --- InputFile-based methods: the actual implementation, storage-agnostic ---

    /** Uses {@link ParquetFooterCache}, so only meaningful for a stable local path — not used for the InputFile case, which always re-reads the footer (no cache key concept for a remote InputFile yet). */
    public Schema readSchema(InputFile inputFile, List<String> projectedColumns,
                              Map<String, String> partitionValues) throws IOException {
        MessageType fullSchema = readFooterSchema(inputFile);
        List<String> columns = resolveColumns(projectedColumns, fullSchema, partitionValues.keySet());
        return ArrowSchemaMapper.toArrowSchema(fullSchema, columns, partitionValues.keySet());
    }

    public VectorSchemaRoot read(InputFile inputFile, BufferAllocator allocator, List<String> projectedColumns,
                                  Predicate residualPredicate, Map<String, String> partitionValues) throws IOException {

        try (ParquetFileReader fileReader = ParquetFileReader.open(inputFile)) {
            MessageType fullSchema = fileReader.getFooter().getFileMetaData().getSchema();
            Set<String> partitionColumnNames = partitionValues.keySet();

            // Output columns — what the caller asked to receive back.
            List<String> outputColumns = resolveColumns(projectedColumns, fullSchema, partitionColumnNames);

            // Physical read set = output columns UNION predicate columns.
            // This is the fix for the projection-pushdown bug: a predicate
            // on is_active with output columns [company, title] previously
            // built a read schema with only company/title, then tried to
            // evaluate is_active against a column that was never decoded —
            // InvalidRecordException.
            // We read the extra predicate column(s), filter, then drop them
            // before returning so the output schema still only contains what
            // the caller asked for.
            Set<String> predicateColumnNames = PredicateColumns.collect(residualPredicate);
            List<String> physicalOutputColumns = new ArrayList<>(outputColumns);
            List<String> predicateOnlyColumns = new ArrayList<>();
            for (String col : predicateColumnNames) {
                if (!outputColumns.contains(col)
                        && !partitionColumnNames.contains(col)
                        && ArrowSchemaMapper.containsField(fullSchema, col)) {
                    physicalOutputColumns.add(col);
                    predicateOnlyColumns.add(col);
                }
            }

            List<String> physicalColumns = physicalOutputColumns.stream()
                    .filter(c -> ArrowSchemaMapper.containsField(fullSchema, c))
                    .collect(Collectors.toList());

            // Split into primitive (ColumnReader-decoded, no Group at all)
            // vs. nested (still Group-decoded via NestedTypeDecoder, scoped
            // to just these columns) — run in lockstep per row group below.
            // No predicate ever references a nested column (PredicateMatcher's
            // callers only ever look up primitive columns), so this split is
            // safe regardless of what residualPredicate contains.
            List<Type> primitiveParquetTypes = new ArrayList<>();
            List<Type> nestedParquetTypes = new ArrayList<>();
            for (String column : physicalColumns) {
                Type type = fullSchema.getType(column);
                if (type.isPrimitive()) {
                    primitiveParquetTypes.add(type);
                } else {
                    nestedParquetTypes.add(type);
                }
            }
            MessageType primitiveOnlySchema = new MessageType(fullSchema.getName(), primitiveParquetTypes);
            MessageType nestedOnlySchema = nestedParquetTypes.isEmpty()
                    ? null : new MessageType(fullSchema.getName(), nestedParquetTypes);
            boolean hasNestedColumns = nestedOnlySchema != null;
            String createdBy = fileReader.getFooter().getFileMetaData().getCreatedBy();

            // Arrow schema for the internal decode — includes predicate-only
            // columns so the residual predicate can be evaluated against them.
            Schema decodeArrowSchema = ArrowSchemaMapper.toArrowSchema(fullSchema, physicalOutputColumns, partitionColumnNames);
            VectorSchemaRoot decodeRoot = VectorSchemaRoot.create(decodeArrowSchema, allocator);
            decodeRoot.allocateNew();

            List<BlockMetaData> blocks = fileReader.getFooter().getBlocks();
            boolean[] keepRowGroup = RowGroupPruner.pruneMask(blocks, residualPredicate);

            int destRow = 0;
            for (int i = 0; i < blocks.size(); i++) {
                if (!keepRowGroup[i]) {
                    fileReader.skipNextRowGroup();
                    continue;
                }

                PageReadStore pages = fileReader.readNextRowGroup();

                // One DecodedPrimitiveColumn per primitive column, each
                // wrapping a ColumnReader bound to THIS row group's pages —
                // rebuilt fresh per row group, same as the old per-row-group
                // RecordReader/MessageColumnIO construction this replaces.
                Map<String, DecodedPrimitiveColumn> primitiveColumnsByName = new LinkedHashMap<>();
                if (!primitiveParquetTypes.isEmpty()) {
                    ColumnReadStoreImpl columnReadStore = new ColumnReadStoreImpl(
                            pages, new GroupRecordConverter(primitiveOnlySchema).getRootConverter(),
                            primitiveOnlySchema, createdBy);
                    for (Type type : primitiveParquetTypes) {
                        PrimitiveType primitiveType = type.asPrimitiveType();
                        ColumnDescriptor descriptor = primitiveOnlySchema.getColumnDescription(new String[] {type.getName()});
                        ColumnReader reader = columnReadStore.getColumnReader(descriptor);
                        Integer decimalScale = null;
                        if (primitiveType.getLogicalTypeAnnotation()
                                instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimalType) {
                            decimalScale = decimalType.getScale();
                        }
                        LogicalTypeAnnotation.TimeUnit timestampUnit = null;
                        if (primitiveType.getLogicalTypeAnnotation()
                                instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampType) {
                            timestampUnit = timestampType.getUnit();
                        }
                        boolean isDate = primitiveType.getLogicalTypeAnnotation()
                                instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation;
                        boolean isRawBinary = decimalScale == null
                                && primitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
                                && !(primitiveType.getLogicalTypeAnnotation()
                                        instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation);
                        primitiveColumnsByName.put(type.getName(), new DecodedPrimitiveColumn(
                                type.getName(), primitiveType.getPrimitiveTypeName(), decimalScale, timestampUnit,
                                isDate, isRawBinary, reader, descriptor.getMaxDefinitionLevel()));
                    }
                }

                RecordReader<Group> nestedRecordReader = null;
                if (hasNestedColumns) {
                    MessageColumnIO nestedColumnIO = new ColumnIOFactory().getColumnIO(nestedOnlySchema, fullSchema);
                    nestedRecordReader = nestedColumnIO.getRecordReader(pages, new GroupRecordConverter(nestedOnlySchema));
                }

                List<CellAppender> appenders = new ArrayList<>();
                for (String column : physicalOutputColumns) {
                    FieldVector vector = decodeRoot.getVector(column);
                    DecodedPrimitiveColumn primitiveColumn = primitiveColumnsByName.get(column);
                    if (primitiveColumn != null) {
                        appenders.add((row, destIndex) -> primitiveColumn.writeTo(vector, destIndex));
                    } else if (physicalColumns.contains(column)) {
                        // Nested type (LIST/MAP/STRUCT, any depth) -- the cast to the
                        // right vector subtype lives inside NestedTypeDecoder itself.
                        Type parquetType = fullSchema.getType(column);
                        final Type capturedType = parquetType;
                        final FieldVector capturedVector = vector;
                        final String capturedColumn = column;
                        appenders.add((row, destIndex) ->
                                NestedTypeDecoder.appendValue(row, capturedColumn, capturedType, capturedVector, destIndex));
                    } else {
                        appenders.add(new PartitionValueAppender((VarCharVector) vector, partitionValues.get(column)));
                    }
                }

                // Built once per row group, not per row -- primitiveColumnsByName
                // itself doesn't change row to row, only the values it holds do.
                Function<String, Object> predicateValueReader =
                        columnName -> primitiveColumnsByName.get(columnName).predicateValue();

                long rowCountInGroup = pages.getRowCount();
                for (long r = 0; r < rowCountInGroup; r++) {
                    // Always read the nested reader (if any), even on a row
                    // that will fail the predicate, so its row index stays in
                    // lockstep with the primitive ColumnReaders below.
                    Group nestedRow = hasNestedColumns ? nestedRecordReader.read() : null;
                    for (DecodedPrimitiveColumn col : primitiveColumnsByName.values()) {
                        col.decodeCurrentRow();
                    }

                    boolean matches = PredicateMatcher.matches(residualPredicate, predicateValueReader);

                    if (matches) {
                        for (CellAppender appender : appenders) {
                            appender.append(nestedRow, destRow);
                        }
                        destRow++;
                    }
                }
            }

            decodeRoot.setRowCount(destRow);

            // Drop predicate-only columns from the output so the caller
            // only sees what they asked for, even though we read more.
            if (predicateOnlyColumns.isEmpty()) {
                return decodeRoot;
            }
            Schema outputArrowSchema = ArrowSchemaMapper.toArrowSchema(fullSchema, outputColumns, partitionColumnNames);
            VectorSchemaRoot outputRoot = VectorSchemaRoot.create(outputArrowSchema, allocator);
            outputRoot.allocateNew();
            for (String col : outputColumns) {
                FieldVector src = decodeRoot.getVector(col);
                FieldVector dst = outputRoot.getVector(col);
                for (int r = 0; r < destRow; r++) {
                    dst.copyFromSafe(r, r, src);
                }
            }
            outputRoot.setRowCount(destRow);
            decodeRoot.close();
            return outputRoot;
        }
    }

    private MessageType readFooterSchema(InputFile inputFile) throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(inputFile)) {
            return fileReader.getFooter().getFileMetaData().getSchema();
        }
    }

    private static List<String> resolveColumns(List<String> projectedColumns, MessageType fullSchema,
                                                 Set<String> partitionColumnNames) {
        if (projectedColumns != null && !projectedColumns.isEmpty()) {
            return projectedColumns;
        }
        Set<String> defaultColumns = new LinkedHashSet<>();
        fullSchema.getFields().forEach(f -> defaultColumns.add(f.getName()));
        defaultColumns.addAll(partitionColumnNames);
        return new ArrayList<>(defaultColumns);
    }
}
