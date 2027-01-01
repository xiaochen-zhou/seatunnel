/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.paimon.utils;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;

import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryArrayWriter;
import org.apache.paimon.data.BinaryMap;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryWriter;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalArraySerializer;
import org.apache.paimon.data.serializer.InternalMapSerializer;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.serializer.Serializer;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.DateTimeUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** The converter for converting {@link InternalRow} and {@link SeaTunnelRow} */
public class RowConverter {

    private static final int STRING_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.STRING());
    private static final int BOOLEAN_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.BOOLEAN());
    private static final int TINYINT_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.TINYINT());
    private static final int SMALLINT_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.SMALLINT());
    private static final int INT_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.INT());
    private static final int BIGINT_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.BIGINT());
    private static final int FLOAT_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.FLOAT());
    private static final int DOUBLE_ARRAY_ELEMENT_SIZE =
            BinaryArray.calculateFixLengthPartSize(DataTypes.DOUBLE());

    private RowConverter() {}

    /**
     * Convert Paimon array {@link InternalArray} to SeaTunnel array.
     *
     * @param array Paimon array object
     * @param dataType Data type of the array
     * @return SeaTunnel array object
     */
    public static Object convertArrayType(
            String fieldName, InternalArray array, SeaTunnelDataType<?> dataType) {
        switch (dataType.getSqlType()) {
            case STRING:
                String[] strings = new String[array.size()];
                for (int j = 0; j < strings.length; j++) {
                    strings[j] = array.getString(j).toString();
                }
                return strings;
            case BOOLEAN:
                Boolean[] booleans = new Boolean[array.size()];
                for (int j = 0; j < booleans.length; j++) {
                    booleans[j] = array.getBoolean(j);
                }
                return booleans;
            case TINYINT:
                Byte[] bytes = new Byte[array.size()];
                for (int j = 0; j < bytes.length; j++) {
                    bytes[j] = array.getByte(j);
                }
                return bytes;
            case SMALLINT:
                Short[] shorts = new Short[array.size()];
                for (int j = 0; j < shorts.length; j++) {
                    shorts[j] = array.getShort(j);
                }
                return shorts;
            case INT:
                Integer[] integers = new Integer[array.size()];
                for (int j = 0; j < integers.length; j++) {
                    integers[j] = array.getInt(j);
                }
                return integers;
            case BIGINT:
                Long[] longs = new Long[array.size()];
                for (int j = 0; j < longs.length; j++) {
                    longs[j] = array.getLong(j);
                }
                return longs;
            case FLOAT:
                Float[] floats = new Float[array.size()];
                for (int j = 0; j < floats.length; j++) {
                    floats[j] = array.getFloat(j);
                }
                return floats;
            case DOUBLE:
                Double[] doubles = new Double[array.size()];
                for (int j = 0; j < doubles.length; j++) {
                    doubles[j] = array.getDouble(j);
                }
                return doubles;
            default:
                throw CommonError.unsupportedArrayGenericType(
                        PaimonBaseOptions.CONNECTOR_IDENTITY,
                        dataType.getSqlType().toString(),
                        fieldName);
        }
    }

    /**
     * Convert SeaTunnel array to Paimon array {@link InternalArray}
     *
     * @param array SeaTunnel array object
     * @param dataType SeaTunnel array data type
     * @return Paimon array object {@link BinaryArray}
     */
    public static BinaryArray reconvert(
            String fieldName, Object array, SeaTunnelDataType<?> dataType) {
        Object[] elements = (Object[]) array;
        int length = elements.length;
        BinaryArray binaryArray = new BinaryArray();
        BinaryArrayWriter binaryArrayWriter;
        switch (dataType.getSqlType()) {
            case STRING:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, STRING_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeString(i, BinaryString.fromString((String) elements[i]));
                }
                break;
            case BOOLEAN:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, BOOLEAN_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeBoolean(i, (Boolean) elements[i]);
                }
                break;
            case TINYINT:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, TINYINT_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeByte(i, (Byte) elements[i]);
                }
                break;
            case SMALLINT:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, SMALLINT_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeShort(i, (Short) elements[i]);
                }
                break;
            case INT:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, INT_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeInt(i, (Integer) elements[i]);
                }
                break;
            case BIGINT:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, BIGINT_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeLong(i, (Long) elements[i]);
                }
                break;
            case FLOAT:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, FLOAT_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeFloat(i, (Float) elements[i]);
                }
                break;
            case DOUBLE:
                binaryArrayWriter =
                        new BinaryArrayWriter(binaryArray, length, DOUBLE_ARRAY_ELEMENT_SIZE);
                for (int i = 0; i < length; i++) {
                    binaryArrayWriter.writeDouble(i, (Double) elements[i]);
                }
                break;
            default:
                throw CommonError.unsupportedArrayGenericType(
                        PaimonBaseOptions.CONNECTOR_IDENTITY,
                        dataType.getSqlType().toString(),
                        fieldName);
        }
        binaryArrayWriter.complete();
        return binaryArray;
    }

    /**
     * Convert Paimon row {@link InternalRow} to SeaTunnelRow {@link SeaTunnelRow}
     *
     * @param rowData Paimon row object
     * @param seaTunnelRowType SeaTunnel row type
     * @return SeaTunnel row
     */
    public static SeaTunnelRow convert(
            InternalRow rowData, SeaTunnelRowType seaTunnelRowType, TableSchema tableSchema) {
        return convert(
                rowData, seaTunnelRowType, resolveReadMapping(seaTunnelRowType, tableSchema));
    }

    /**
     * Convert Paimon row {@link InternalRow} to {@link SeaTunnelRow} using a precomputed {@link
     * ReadMapping}.
     *
     * @param rowData Paimon row object
     * @param seaTunnelRowType SeaTunnel row type
     * @param readMapping Precomputed read metadata for timestamp precisions and nested {@code ROW}
     *     fields
     * @return SeaTunnel row
     */
    public static SeaTunnelRow convert(
            InternalRow rowData, SeaTunnelRowType seaTunnelRowType, ReadMapping readMapping) {
        ReadMapping resolvedMapping = readMapping != null ? readMapping : ReadMapping.EMPTY;
        Object[] objects = new Object[seaTunnelRowType.getTotalFields()];
        for (int i = 0; i < objects.length; i++) {
            // judge the field is or not equals null
            if (rowData.isNullAt(i)) {
                objects[i] = null;
                continue;
            }
            SeaTunnelDataType<?> fieldType = seaTunnelRowType.getFieldType(i);
            String fieldName = seaTunnelRowType.getFieldName(i);
            switch (fieldType.getSqlType()) {
                case TINYINT:
                    objects[i] = rowData.getByte(i);
                    break;
                case SMALLINT:
                    objects[i] = rowData.getShort(i);
                    break;
                case INT:
                    objects[i] = rowData.getInt(i);
                    break;
                case BIGINT:
                    objects[i] = rowData.getLong(i);
                    break;
                case FLOAT:
                    objects[i] = rowData.getFloat(i);
                    break;
                case DOUBLE:
                    objects[i] = rowData.getDouble(i);
                    break;
                case DECIMAL:
                    Decimal decimal =
                            rowData.getDecimal(
                                    i,
                                    ((DecimalType) fieldType).getPrecision(),
                                    ((DecimalType) fieldType).getScale());
                    objects[i] = decimal.toBigDecimal();
                    break;
                case STRING:
                    objects[i] = rowData.getString(i).toString();
                    break;
                case BOOLEAN:
                    objects[i] = rowData.getBoolean(i);
                    break;
                case BYTES:
                    objects[i] = rowData.getBinary(i);
                    break;
                case DATE:
                    int dateInt = rowData.getInt(i);
                    objects[i] = DateTimeUtils.toLocalDate(dateInt);
                    break;
                case TIMESTAMP:
                    int precision =
                            resolvedMapping.timestampPrecision(i, TimestampType.DEFAULT_PRECISION);
                    Timestamp timestamp = rowData.getTimestamp(i, precision);
                    objects[i] = timestamp.toLocalDateTime();
                    break;
                case TIMESTAMP_TZ:
                    int tzPrecision =
                            resolvedMapping.timestampPrecision(
                                    i, LocalZonedTimestampType.DEFAULT_PRECISION);
                    Timestamp tzTimestamp = rowData.getTimestamp(i, tzPrecision);
                    objects[i] =
                            Instant.ofEpochMilli(tzTimestamp.getMillisecond())
                                    .atOffset(ZoneOffset.UTC);
                    break;
                case ARRAY:
                    InternalArray paimonArray = rowData.getArray(i);
                    ArrayType<?, ?> seatunnelArray = (ArrayType<?, ?>) fieldType;
                    objects[i] =
                            convertArrayType(
                                    fieldName, paimonArray, seatunnelArray.getElementType());
                    break;
                case TIME:
                    int timeInt = rowData.getInt(i);
                    objects[i] = DateTimeUtils.toLocalTime(timeInt);
                    break;
                case MAP:
                    MapType<?, ?> mapType = (MapType<?, ?>) fieldType;
                    InternalMap map = rowData.getMap(i);
                    InternalArray keyArray = map.keyArray();
                    InternalArray valueArray = map.valueArray();
                    SeaTunnelDataType<?> keyType = mapType.getKeyType();
                    SeaTunnelDataType<?> valueType = mapType.getValueType();
                    Object[] key = (Object[]) convertArrayType(fieldName, keyArray, keyType);
                    Object[] value = (Object[]) convertArrayType(fieldName, valueArray, valueType);
                    Map<Object, Object> mapData = new HashMap<>(key.length * 4 / 3 + 1);
                    for (int j = 0; j < key.length; j++) {
                        mapData.put(key[j], value[j]);
                    }
                    objects[i] = mapData;
                    break;
                case ROW:
                    SeaTunnelRowType nestedRowType = (SeaTunnelRowType) fieldType;
                    InternalRow row = rowData.getRow(i, nestedRowType.getTotalFields());
                    objects[i] = convert(row, nestedRowType, resolvedMapping.nestedMapping(i));
                    break;
                default:
                    throw CommonError.unsupportedDataType(
                            PaimonBaseOptions.CONNECTOR_IDENTITY,
                            fieldType.getSqlType().toString(),
                            fieldName);
            }
        }
        return new SeaTunnelRow(objects);
    }

    /**
     * Convert SeaTunnel row {@link SeaTunnelRow} to Paimon row {@link InternalRow}
     *
     * @param seaTunnelRow SeaTunnel row object
     * @param seaTunnelRowType SeaTunnel row type
     * @param sinkTableSchema Paimon table schema
     * @return Paimon row object
     */
    public static InternalRow reconvert(
            SeaTunnelRow seaTunnelRow,
            SeaTunnelRowType seaTunnelRowType,
            TableSchema sinkTableSchema) {
        return reconvert(seaTunnelRow, seaTunnelRowType, sinkTableSchema.fields(), null);
    }

    /**
     * Convert SeaTunnel row {@link SeaTunnelRow} to Paimon row {@link InternalRow} using a
     * precomputed {@link FieldMapping}.
     *
     * @param seaTunnelRow SeaTunnel row object
     * @param seaTunnelRowType SeaTunnel row type
     * @param sinkTableSchema Paimon table schema
     * @param fieldMapping Precomputed source-to-sink field index mapping, or {@code null} to
     *     resolve on demand
     * @return Paimon row object
     */
    public static InternalRow reconvert(
            SeaTunnelRow seaTunnelRow,
            SeaTunnelRowType seaTunnelRowType,
            TableSchema sinkTableSchema,
            FieldMapping fieldMapping) {
        return reconvert(seaTunnelRow, seaTunnelRowType, sinkTableSchema.fields(), fieldMapping);
    }

    private static InternalRow reconvert(
            SeaTunnelRow seaTunnelRow,
            SeaTunnelRowType seaTunnelRowType,
            List<DataField> sinkFields,
            FieldMapping fieldMapping) {
        int sourceTotalFields = seaTunnelRowType.getTotalFields();
        if (sourceTotalFields != sinkFields.size()) {
            throw CommonError.writeRowErrorWithFieldsCountNotMatch(
                    PaimonBaseOptions.CONNECTOR_IDENTITY, sourceTotalFields, sinkFields.size());
        }
        BinaryRow binaryRow = new BinaryRow(sourceTotalFields);
        BinaryWriter binaryWriter = new BinaryRowWriter(binaryRow);
        // Convert SeaTunnel RowKind to Paimon RowKind
        org.apache.paimon.types.RowKind rowKind =
                RowKindConverter.convertSeaTunnelRowKind2PaimonRowKind(seaTunnelRow.getRowKind());
        if (rowKind == null) {
            throw CommonError.unsupportedRowKind(
                    PaimonBaseOptions.CONNECTOR_IDENTITY,
                    seaTunnelRow.getRowKind().shortString(),
                    seaTunnelRow.getTableId());
        }
        binaryRow.setRowKind(rowKind);
        // Align upstream fields to sink fields by name when their column orders differ.
        FieldMapping resolvedMapping =
                fieldMapping != null
                        ? fieldMapping
                        : resolveFieldMapping(seaTunnelRowType, sinkFields);
        SeaTunnelDataType<?>[] fieldTypes = seaTunnelRowType.getFieldTypes();
        for (int i = 0; i < fieldTypes.length; i++) {
            int sourceIndex = resolvedMapping.sourceIndex(i);
            Object fieldValue = seaTunnelRow.getField(sourceIndex);
            // judge the field is or not equals null
            if (fieldValue == null) {
                binaryWriter.setNullAt(i);
                continue;
            }
            SeaTunnelDataType<?> sourceFieldType = fieldTypes[sourceIndex];
            switch (sourceFieldType.getSqlType()) {
                case TINYINT:
                    binaryWriter.writeByte(i, (Byte) fieldValue);
                    break;
                case SMALLINT:
                    binaryWriter.writeShort(i, (Short) fieldValue);
                    break;
                case INT:
                    binaryWriter.writeInt(i, (Integer) fieldValue);
                    break;
                case BIGINT:
                    binaryWriter.writeLong(i, (Long) fieldValue);
                    break;
                case FLOAT:
                    binaryWriter.writeFloat(i, (Float) fieldValue);
                    break;
                case DOUBLE:
                    binaryWriter.writeDouble(i, (Double) fieldValue);
                    break;
                case DECIMAL:
                    DataField decimalDataField = sinkFields.get(i);
                    org.apache.paimon.types.DecimalType decimalType =
                            (org.apache.paimon.types.DecimalType) decimalDataField.type();
                    BigDecimal decimalValue = (BigDecimal) fieldValue;
                    Decimal decimal =
                            Decimal.fromBigDecimal(
                                    decimalValue,
                                    decimalType.getPrecision(),
                                    decimalType.getScale());
                    if (decimal == null) {
                        throw decimalPrecisionIncompatibleException(
                                decimalDataField, sourceFieldType, decimalValue);
                    }
                    binaryWriter.writeDecimal(i, decimal, decimalType.getPrecision());
                    break;
                case STRING:
                    binaryWriter.writeString(i, BinaryString.fromString((String) fieldValue));
                    break;
                case BYTES:
                    binaryWriter.writeBinary(i, (byte[]) fieldValue);
                    break;
                case BOOLEAN:
                    binaryWriter.writeBoolean(i, (Boolean) fieldValue);
                    break;
                case DATE:
                    binaryWriter.writeInt(i, DateTimeUtils.toInternal((LocalDate) fieldValue));
                    break;
                case TIMESTAMP:
                    int precision = ((TimestampType) sinkFields.get(i).type()).getPrecision();
                    LocalDateTime datetime = (LocalDateTime) fieldValue;
                    binaryWriter.writeTimestamp(
                            i, Timestamp.fromLocalDateTime(datetime), precision);
                    break;
                case TIMESTAMP_TZ:
                    int tzWritePrecision =
                            ((LocalZonedTimestampType) sinkFields.get(i).type()).getPrecision();
                    Instant instant = ((OffsetDateTime) fieldValue).toInstant();
                    binaryWriter.writeTimestamp(
                            i,
                            Timestamp.fromEpochMillis(
                                    instant.toEpochMilli(), instant.getNano() % 1_000_000),
                            tzWritePrecision);
                    break;
                case TIME:
                    binaryWriter.writeInt(i, DateTimeUtils.toInternal((LocalTime) fieldValue));
                    break;
                case MAP:
                    MapType<?, ?> mapType = (MapType<?, ?>) sourceFieldType;
                    String mapFieldName = seaTunnelRowType.getFieldName(sourceIndex);
                    Map<?, ?> field = (Map<?, ?>) fieldValue;
                    int mapSize = field.size();
                    Object[] keys = new Object[mapSize];
                    Object[] values = new Object[mapSize];
                    int idx = 0;
                    for (Map.Entry<?, ?> entry : field.entrySet()) {
                        keys[idx] = entry.getKey();
                        values[idx] = entry.getValue();
                        idx++;
                    }
                    binaryWriter.writeMap(
                            i,
                            BinaryMap.valueOf(
                                    reconvert(mapFieldName, keys, mapType.getKeyType()),
                                    reconvert(mapFieldName, values, mapType.getValueType())),
                            (InternalMapSerializer) resolvedMapping.fieldSerializer(i));
                    break;
                case ARRAY:
                    ArrayType<?, ?> arrayType = (ArrayType<?, ?>) sourceFieldType;
                    BinaryArray paimonArray =
                            reconvert(
                                    seaTunnelRowType.getFieldName(sourceIndex),
                                    fieldValue,
                                    arrayType.getElementType());
                    binaryWriter.writeArray(
                            i,
                            paimonArray,
                            (InternalArraySerializer) resolvedMapping.fieldSerializer(i));
                    break;
                case ROW:
                    RowType paimonRowType = (RowType) sinkFields.get(i).type();
                    InternalRow paimonRow =
                            reconvert(
                                    (SeaTunnelRow) fieldValue,
                                    (SeaTunnelRowType) sourceFieldType,
                                    paimonRowType.getFields(),
                                    resolvedMapping.nestedMapping(i));
                    binaryWriter.writeRow(
                            i,
                            paimonRow,
                            (InternalRowSerializer) resolvedMapping.fieldSerializer(i));
                    break;
                default:
                    throw CommonError.unsupportedDataType(
                            PaimonBaseOptions.CONNECTOR_IDENTITY,
                            sourceFieldType.getSqlType().toString(),
                            seaTunnelRowType.getFieldName(sourceIndex));
            }
        }
        return binaryRow;
    }

    /**
     * Resolve each sink field's index in {@code rowType} by field name, or return {@code null} when
     * field positions already match. When any sink field does not exist in {@code rowType}, fail
     * with {@code COMMON-30} reporting the unmatched source and sink fields.
     */
    private static int[] resolveSourceFieldIndices(
            SeaTunnelRowType rowType, List<DataField> sinkFields) {
        int totalFields = sinkFields.size();
        boolean aligned = true;
        for (int i = 0; i < totalFields; i++) {
            if (!StringUtils.equals(sinkFields.get(i).name(), rowType.getFieldName(i))) {
                aligned = false;
                break;
            }
        }
        if (aligned) {
            return null;
        }
        Map<String, Integer> sourceNameToIndex = new HashMap<>(totalFields * 2);
        for (int i = 0; i < totalFields; i++) {
            sourceNameToIndex.putIfAbsent(rowType.getFieldName(i), i);
        }
        int[] sourceIndices = new int[totalFields];
        for (int i = 0; i < totalFields; i++) {
            Integer idx = sourceNameToIndex.get(sinkFields.get(i).name());
            if (idx == null) {
                for (DataField sinkField : sinkFields) {
                    sourceNameToIndex.remove(sinkField.name());
                }
                int unmatchedSourceIdx =
                        sourceNameToIndex.getOrDefault(
                                rowType.getFieldName(i),
                                sourceNameToIndex.values().stream()
                                        .min(Integer::compareTo)
                                        .orElse(i));
                String sourceFieldName = rowType.getFieldName(unmatchedSourceIdx);
                SeaTunnelDataType<?> sourceFieldType = rowType.getFieldType(unmatchedSourceIdx);
                DataType exceptDataType =
                        RowTypeConverter.reconvert(sourceFieldName, sourceFieldType);
                DataField exceptDataField =
                        new DataField(unmatchedSourceIdx, sourceFieldName, exceptDataType);
                throw CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                        PaimonBaseOptions.CONNECTOR_IDENTITY,
                        sourceFieldName + StringUtils.SPACE + sourceFieldType.getSqlType(),
                        exceptDataField.asSQLString(),
                        sinkFields.get(i).asSQLString());
            }
            sourceIndices[i] = idx;
        }
        return sourceIndices;
    }

    /**
     * Immutable precomputed mapping from sink field positions to source field positions, including
     * nested {@code ROW} fields and complex field serializers, so writers avoid repeating schema
     * checks and serializer allocations on every row.
     */
    public static final class FieldMapping {
        private static final FieldMapping IDENTITY = new FieldMapping(null, null, null);

        private final int[] sourceIndices;
        private final FieldMapping[] nestedMappings;
        private final Serializer<?>[] fieldSerializers;

        private FieldMapping(
                int[] sourceIndices,
                FieldMapping[] nestedMappings,
                Serializer<?>[] fieldSerializers) {
            this.sourceIndices = sourceIndices;
            this.nestedMappings = nestedMappings;
            this.fieldSerializers = fieldSerializers;
        }

        int sourceIndex(int sinkIndex) {
            return sourceIndices == null ? sinkIndex : sourceIndices[sinkIndex];
        }

        FieldMapping nestedMapping(int sinkIndex) {
            return nestedMappings == null ? null : nestedMappings[sinkIndex];
        }

        Serializer<?> fieldSerializer(int sinkIndex) {
            return fieldSerializers == null ? null : fieldSerializers[sinkIndex];
        }
    }

    /**
     * Immutable precomputed metadata for {@link #convert(InternalRow, SeaTunnelRowType,
     * ReadMapping)}, caching timestamp precisions and nested {@code ROW} mappings per schema.
     */
    public static final class ReadMapping {
        private static final ReadMapping EMPTY = new ReadMapping(null, null);

        private final int[] timestampPrecisions;
        private final ReadMapping[] nestedMappings;

        private ReadMapping(int[] timestampPrecisions, ReadMapping[] nestedMappings) {
            this.timestampPrecisions = timestampPrecisions;
            this.nestedMappings = nestedMappings;
        }

        int timestampPrecision(int fieldIndex, int defaultPrecision) {
            return timestampPrecisions == null ? defaultPrecision : timestampPrecisions[fieldIndex];
        }

        ReadMapping nestedMapping(int fieldIndex) {
            return nestedMappings == null || nestedMappings[fieldIndex] == null
                    ? EMPTY
                    : nestedMappings[fieldIndex];
        }
    }

    /**
     * Precompute the immutable {@link ReadMapping} for {@code seaTunnelRowType} and {@code
     * tableSchema} so readers avoid scanning {@code TableSchema} fields and rebuilding nested
     * schemas on every row.
     */
    public static ReadMapping resolveReadMapping(
            SeaTunnelRowType seaTunnelRowType, TableSchema tableSchema) {
        return resolveReadMapping(seaTunnelRowType, tableSchema.fields());
    }

    private static ReadMapping resolveReadMapping(
            SeaTunnelRowType seaTunnelRowType, List<DataField> paimonFields) {
        int totalFields = seaTunnelRowType.getTotalFields();
        int[] timestampPrecisions = null;
        ReadMapping[] nestedMappings = null;
        for (int i = 0; i < totalFields; i++) {
            SeaTunnelDataType<?> fieldType = seaTunnelRowType.getFieldType(i);
            SqlType sqlType = fieldType.getSqlType();
            if (sqlType == SqlType.TIMESTAMP || sqlType == SqlType.TIMESTAMP_TZ) {
                if (timestampPrecisions == null) {
                    timestampPrecisions = new int[totalFields];
                }
                DataField tsField = findField(paimonFields, i, seaTunnelRowType.getFieldName(i));
                if (sqlType == SqlType.TIMESTAMP) {
                    timestampPrecisions[i] =
                            tsField != null
                                    ? ((TimestampType) tsField.type()).getPrecision()
                                    : TimestampType.DEFAULT_PRECISION;
                } else {
                    timestampPrecisions[i] =
                            tsField != null && tsField.type() instanceof LocalZonedTimestampType
                                    ? ((LocalZonedTimestampType) tsField.type()).getPrecision()
                                    : LocalZonedTimestampType.DEFAULT_PRECISION;
                }
            } else if (sqlType == SqlType.ROW) {
                if (nestedMappings == null) {
                    nestedMappings = new ReadMapping[totalFields];
                }
                DataField rowField = findField(paimonFields, i, seaTunnelRowType.getFieldName(i));
                if (rowField == null && i < paimonFields.size()) {
                    rowField = paimonFields.get(i);
                }
                RowType nestedRowType = (RowType) rowField.type();
                nestedMappings[i] =
                        resolveReadMapping((SeaTunnelRowType) fieldType, nestedRowType.getFields());
            }
        }
        if (timestampPrecisions == null && nestedMappings == null) {
            return ReadMapping.EMPTY;
        }
        return new ReadMapping(timestampPrecisions, nestedMappings);
    }

    private static DataField findField(List<DataField> paimonFields, int index, String fieldName) {
        if (index < paimonFields.size() && paimonFields.get(index).name().equals(fieldName)) {
            return paimonFields.get(index);
        }
        for (DataField field : paimonFields) {
            if (field.name().equals(fieldName)) {
                return field;
            }
        }
        return null;
    }

    /**
     * Precompute the immutable source-to-sink {@link FieldMapping} for {@code seaTunnelRowType} and
     * {@code sinkTableSchema}. Field names, counts, and declared types (including nested {@code
     * ROW} schemas) are validated recursively here so a {@code null} field or parent {@code ROW}
     * still enforces schema compatibility before writing.
     */
    public static FieldMapping resolveFieldMapping(
            SeaTunnelRowType seaTunnelRowType, TableSchema sinkTableSchema) {
        return resolveFieldMapping(seaTunnelRowType, sinkTableSchema.fields());
    }

    private static FieldMapping resolveFieldMapping(
            SeaTunnelRowType seaTunnelRowType, List<DataField> sinkFields) {
        int sourceTotalFields = seaTunnelRowType.getTotalFields();
        if (sourceTotalFields != sinkFields.size()) {
            throw CommonError.writeRowErrorWithFieldsCountNotMatch(
                    PaimonBaseOptions.CONNECTOR_IDENTITY, sourceTotalFields, sinkFields.size());
        }
        int[] sourceFieldIndices = resolveSourceFieldIndices(seaTunnelRowType, sinkFields);
        SeaTunnelDataType<?>[] fieldTypes = seaTunnelRowType.getFieldTypes();
        FieldMapping[] nestedMappings = null;
        Serializer<?>[] fieldSerializers = null;
        for (int i = 0; i < fieldTypes.length; i++) {
            int sourceIndex = sourceFieldIndices == null ? i : sourceFieldIndices[i];
            checkFieldSchemaCompatibility(sourceIndex, i, seaTunnelRowType, sinkFields);
            SeaTunnelDataType<?> sourceFieldType = fieldTypes[sourceIndex];
            DataType sinkFieldType = sinkFields.get(i).type();
            if (sourceFieldType instanceof SeaTunnelRowType && sinkFieldType instanceof RowType) {
                RowType paimonRowType = (RowType) sinkFieldType;
                if (nestedMappings == null) {
                    nestedMappings = new FieldMapping[fieldTypes.length];
                }
                nestedMappings[i] =
                        resolveFieldMapping(
                                (SeaTunnelRowType) sourceFieldType, paimonRowType.getFields());
                if (fieldSerializers == null) {
                    fieldSerializers = new Serializer<?>[fieldTypes.length];
                }
                fieldSerializers[i] = new InternalRowSerializer(paimonRowType);
            } else if (sourceFieldType instanceof ArrayType
                    && sinkFieldType instanceof org.apache.paimon.types.ArrayType) {
                if (fieldSerializers == null) {
                    fieldSerializers = new Serializer<?>[fieldTypes.length];
                }
                fieldSerializers[i] =
                        new InternalArraySerializer(
                                ((org.apache.paimon.types.ArrayType) sinkFieldType)
                                        .getElementType());
            } else if (sourceFieldType instanceof MapType
                    && sinkFieldType instanceof org.apache.paimon.types.MapType) {
                org.apache.paimon.types.MapType paimonMapType =
                        (org.apache.paimon.types.MapType) sinkFieldType;
                if (fieldSerializers == null) {
                    fieldSerializers = new Serializer<?>[fieldTypes.length];
                }
                fieldSerializers[i] =
                        new InternalMapSerializer(
                                paimonMapType.getKeyType(), paimonMapType.getValueType());
            }
        }
        if (sourceFieldIndices == null && nestedMappings == null && fieldSerializers == null) {
            return FieldMapping.IDENTITY;
        }
        return new FieldMapping(sourceFieldIndices, nestedMappings, fieldSerializers);
    }

    private static void checkFieldSchemaCompatibility(
            int sourceIndex,
            int sinkIndex,
            SeaTunnelRowType seaTunnelRowType,
            List<DataField> fields) {
        String sourceFieldName = seaTunnelRowType.getFieldName(sourceIndex);
        SeaTunnelDataType<?> sourceFieldType = seaTunnelRowType.getFieldType(sourceIndex);
        DataField sinkDataField = fields.get(sinkIndex);
        DataType exceptDataType = RowTypeConverter.reconvert(sourceFieldName, sourceFieldType);
        DataType sinkDataType = sinkDataField.type();
        if (!exceptDataType.getTypeRoot().equals(sinkDataType.getTypeRoot())
                || !StringUtils.equals(sourceFieldName, sinkDataField.name())) {
            DataField exceptDataField = new DataField(sinkIndex, sourceFieldName, exceptDataType);
            throw CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                    PaimonBaseOptions.CONNECTOR_IDENTITY,
                    sourceFieldName + StringUtils.SPACE + sourceFieldType.getSqlType(),
                    exceptDataField.asSQLString(),
                    sinkDataField.asSQLString());
        }
        if (sourceFieldType instanceof DecimalType
                && sinkDataType instanceof org.apache.paimon.types.DecimalType) {
            DecimalType sourceDecimalType = (DecimalType) sourceFieldType;
            org.apache.paimon.types.DecimalType sinkDecimalType =
                    (org.apache.paimon.types.DecimalType) sinkDataType;
            if (sinkDecimalType.getPrecision() < sourceDecimalType.getPrecision()
                    || sinkDecimalType.getScale() < sourceDecimalType.getScale()) {
                DataField exceptDataField =
                        new DataField(sinkIndex, sourceFieldName, exceptDataType);
                throw CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                        PaimonBaseOptions.CONNECTOR_IDENTITY,
                        sourceFieldName + StringUtils.SPACE + sourceFieldType.getSqlType(),
                        exceptDataField.asSQLString(),
                        sinkDataField.asSQLString());
            }
        }
    }

    private static PaimonConnectorException decimalPrecisionIncompatibleException(
            DataField sinkDataField, SeaTunnelDataType<?> sourceFieldType, BigDecimal fieldValue) {
        String fieldName = sinkDataField.name();
        DataField exceptDataField =
                new DataField(
                        sinkDataField.id(),
                        fieldName,
                        RowTypeConverter.reconvert(fieldName, sourceFieldType));
        String message =
                String.format(
                        "`%s` field value is: %s, except field schema of sink is %s, but the field in sink table with actual schema is %s. Please check the schema of the sink table.",
                        fieldName,
                        fieldValue,
                        exceptDataField.asSQLString(),
                        sinkDataField.asSQLString());
        return new PaimonConnectorException(
                PaimonConnectorErrorCode.DECIMAL_PRECISION_INCOMPATIBLE, message);
    }
}
