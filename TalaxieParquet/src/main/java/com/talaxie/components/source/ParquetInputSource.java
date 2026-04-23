/*
 * Développé par : Hervé Ciaravolo / Red-belt
 */
package com.talaxie.components.source;

import com.talaxie.components.dataset.ParquetInputDataset;
import com.talaxie.components.service.LocalInputFile;
import com.talaxie.components.service.ParquetUtils;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.talend.sdk.component.api.configuration.Option;
import org.talend.sdk.component.api.input.Producer;
import org.talend.sdk.component.api.meta.Documentation;
import org.talend.sdk.component.api.record.Record;
import org.talend.sdk.component.api.service.record.RecordBuilderFactory;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.io.IOException;
import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;

@Documentation("Low-level Parquet reader without Hadoop FS, compatible with Talend Studio.")
public class ParquetInputSource implements Serializable {

    private static final ZoneId UTC_ZONE_ID = ZoneId.of("UTC");

    private final ParquetInputMapperConfiguration configuration;
    private final RecordBuilderFactory recordBuilderFactory;

    private transient ParquetFileReader fileReader;
    private transient MessageType schema;
    private transient PageReadStore currentGroup;
    private transient Map<String, ColumnReader> columnReaders;
    private long rowsRemaining;

    public ParquetInputSource(@Option("configuration") final ParquetInputMapperConfiguration configuration, final RecordBuilderFactory recordBuilderFactory) {
        this.configuration = configuration;
        this.recordBuilderFactory = recordBuilderFactory;
        this.initFields();
    }

    private void initFields() {
        this.fileReader = null;
        this.schema = null;
        this.currentGroup = null;
        this.columnReaders = null;
        this.rowsRemaining = 0L;
    }

    @PostConstruct
    public void init() {
        ParquetInputDataset dataset = configuration.getDataset();
        String path = dataset.getPath();

        try {
            LocalInputFile inputFile = new LocalInputFile(path);
            this.fileReader = ParquetFileReader.open(inputFile);

            ParquetMetadata footer = fileReader.getFooter();
            this.schema = footer.getFileMetaData().getSchema();

            loadNextRowGroup();
        } catch (IOException e) {
            throw new IllegalStateException("Unable to open Parquet file: " + path, e);
        }
    }

    private void loadNextRowGroup() throws IOException {
        this.currentGroup = fileReader.readNextRowGroup();

        if (currentGroup == null) {
            this.columnReaders = null;
            this.rowsRemaining = 0;
            return;
        }

        this.columnReaders = ParquetUtils.buildColumnReaders(schema, currentGroup);
        this.rowsRemaining = currentGroup.getRowCount();
    }

    @Producer
    public Record next() {
        try {
            if (columnReaders == null || rowsRemaining == 0) {
                loadNextRowGroup();
                if (columnReaders == null) {
                    return null;
                }
            }

            Record.Builder builder = recordBuilderFactory.newRecordBuilder();

            for (Map.Entry<String, ColumnReader> entry : columnReaders.entrySet()) {
                String colName = entry.getKey();
                ColumnReader reader = entry.getValue();

                ColumnDescriptor descriptor = reader.getDescriptor();
                PrimitiveType primitiveType = descriptor.getPrimitiveType();
                PrimitiveTypeName physicalType = primitiveType.getPrimitiveTypeName();
                LogicalTypeAnnotation logicalType = primitiveType.getLogicalTypeAnnotation();
                OriginalType originalType = primitiveType.getOriginalType();

                if (isCurrentValueNull(reader, descriptor)) {
                    writeNullValue(builder, colName, physicalType, logicalType, originalType);
                    reader.consume();
                    continue;
                }

                switch (physicalType) {
                    case BOOLEAN:
                        builder.withBoolean(colName, reader.getBoolean());
                        break;

                    case INT32:
                        if (logicalType instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation || originalType == OriginalType.DATE) {
                            int daysSinceEpoch = reader.getInteger();
                            LocalDate localDate = LocalDate.ofEpochDay(daysSinceEpoch);
                            ZonedDateTime zonedDateTime = localDate.atStartOfDay(UTC_ZONE_ID);
                            builder.withDateTime(colName, zonedDateTime);
                        } else {
                            builder.withInt(colName, reader.getInteger());
                        }
                        break;

                    case INT64:
                        if (logicalType instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampLogicalTypeAnnotation) {
                            long rawValue = reader.getLong();
                            ZonedDateTime zonedDateTime = toZonedDateTime(rawValue, timestampLogicalTypeAnnotation);
                            builder.withDateTime(colName, zonedDateTime);
                        } else {
                            builder.withLong(colName, reader.getLong());
                        }
                        break;

                    case FLOAT:
                        builder.withFloat(colName, reader.getFloat());
                        break;

                    case DOUBLE:
                        builder.withDouble(colName, reader.getDouble());
                        break;

                    case BINARY:
                        builder.withString(colName, reader.getBinary().toStringUsingUTF8());
                        break;

                    default:
                        System.out.println("Unsupported type: " + physicalType + " (logical=" + logicalType + ", original=" + originalType + ")");
                        builder.withString(colName, null);
                        break;
                }

                reader.consume();
            }

            rowsRemaining--;
            return builder.build();
        } catch (Exception e) {
            throw new IllegalStateException("Error reading Parquet row", e);
        }
    }

    private boolean isCurrentValueNull(ColumnReader reader, ColumnDescriptor descriptor) {
        return reader.getCurrentDefinitionLevel() < descriptor.getMaxDefinitionLevel();
    }

    private void writeNullValue(Record.Builder builder, String colName, PrimitiveTypeName physicalType, LogicalTypeAnnotation logicalType, OriginalType originalType) {
        switch (physicalType) {
            case INT32:
                if (logicalType instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation || originalType == OriginalType.DATE) {
                    builder.withDateTime(colName, (ZonedDateTime) null);
                }
                break;

            case INT64:
                if (logicalType instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation) {
                    builder.withDateTime(colName, (ZonedDateTime) null);
                }
                break;

            case BINARY:
                builder.withString(colName, null);
                break;

            case BOOLEAN:
            case FLOAT:
            case DOUBLE:
            default:
                // Ne rien écrire pour représenter null
                break;
        }
    }

    private ZonedDateTime toZonedDateTime(long rawValue, LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampLogicalTypeAnnotation) {
        Instant instant;

        switch (timestampLogicalTypeAnnotation.getUnit()) {
            case MILLIS:
                instant = Instant.ofEpochMilli(rawValue);
                break;

            case MICROS:
                instant = Instant.ofEpochSecond(rawValue / 1_000_000L, (rawValue % 1_000_000L) * 1_000L);
                break;

            case NANOS:
                instant = Instant.ofEpochSecond(rawValue / 1_000_000_000L, rawValue % 1_000_000_000L);
                break;

            default:
                instant = Instant.ofEpochMilli(rawValue);
                break;
        }

        return instant.atZone(UTC_ZONE_ID);
    }

    @PreDestroy
    public void release() {
        try {
            if (fileReader != null) {
                fileReader.close();
            }
        } catch (IOException ignored) {
            // Rien
        }
    }
}