package com.labuk.labukdb.core.decode;

import org.apache.parquet.example.data.Group;

/**
 * Appends one column's value, for one row, into the matching Arrow vector
 * at a given destination index. Three kinds of implementation:
 *
 * <ul>
 *   <li>A lambda over {@link DecodedPrimitiveColumn#writeTo} — primitive
 *       Parquet columns; the {@code Group} parameter is ignored, since
 *       this path never builds one at all (that's the whole point of
 *       {@link DecodedPrimitiveColumn}).</li>
 *   <li>A lambda over {@link NestedTypeDecoder#appendValue} — LIST/MAP/
 *       STRUCT columns; reads a different value per row from a decoded
 *       {@code Group}, scoped to just the nested columns.</li>
 *   <li>{@link PartitionValueAppender} — Hive-style partition columns;
 *       writes the same constant for every row in a file, since a file's
 *       partition value never varies row to row. The {@code Group}
 *       parameter is ignored in this case too — the value doesn't come
 *       from the row at all.</li>
 * </ul>
 *
 * Having all three behind one interface is what lets {@code ParquetToArrowReader}
 * build one flat list of column fillers, in the requested output order,
 * without caring at the call site which kind of column each one is.
 */
interface CellAppender {
    void append(Group row, int destIndex);
}
