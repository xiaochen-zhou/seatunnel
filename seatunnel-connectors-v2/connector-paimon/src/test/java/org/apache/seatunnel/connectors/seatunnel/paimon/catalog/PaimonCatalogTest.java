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

package org.apache.seatunnel.connectors.seatunnel.paimon.catalog;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.exception.TableNotExistException;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@Slf4j
public class PaimonCatalogTest {

    private PaimonCatalog paimonCatalog;
    private TableSchema.Builder schemaBuilder;
    private final String CATALOG_NAME = "paimon_catalog";
    private final String DATABASE_NAME = "default";
    private final String TABLE_NAME = "test_table";

    @BeforeEach
    public void before() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", TABLE_NAME);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "-1");
        writeProps.put("bucket-key", "c_string");
        properties.put("paimon.table.write-props", writeProps);
        ReadonlyConfig config = ReadonlyConfig.fromMap(properties);
        paimonCatalog = new PaimonCatalog(CATALOG_NAME, config);
        paimonCatalog.open();
        paimonCatalog.createDatabase(TablePath.of(DATABASE_NAME, TABLE_NAME), false);
        this.schemaBuilder =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "c_map",
                                        new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .column(
                                PhysicalColumn.of(
                                        "c_array",
                                        ArrayType.STRING_ARRAY_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_array"))
                        .column(
                                PhysicalColumn.of(
                                        "c_string",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_string"))
                        .column(
                                PhysicalColumn.of(
                                        "c_boolean",
                                        BasicType.BOOLEAN_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_boolean"))
                        .column(
                                PhysicalColumn.of(
                                        "c_tinyint",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_tinyint"))
                        .column(
                                PhysicalColumn.of(
                                        "c_smallint",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_smallint"))
                        .column(
                                PhysicalColumn.of(
                                        "c_int",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_int"))
                        .column(
                                PhysicalColumn.of(
                                        "c_bigint",
                                        BasicType.LONG_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_bigint"))
                        .column(
                                PhysicalColumn.of(
                                        "c_float",
                                        BasicType.FLOAT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_float"))
                        .column(
                                PhysicalColumn.of(
                                        "c_double",
                                        BasicType.DOUBLE_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_double"))
                        .column(
                                PhysicalColumn.of(
                                        "c_decimal",
                                        new DecimalType(10, 2),
                                        (Long) null,
                                        false,
                                        null,
                                        "c_decimal"))
                        .column(
                                PhysicalColumn.of(
                                        "c_bytes",
                                        BasicType.BYTE_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_bytes"))
                        .column(
                                PhysicalColumn.of(
                                        "c_date",
                                        LocalTimeType.LOCAL_DATE_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_date"))
                        .column(
                                PhysicalColumn.of(
                                        "c_timestamp",
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_timestamp"))
                        .column(
                                PhysicalColumn.of(
                                        "c_time",
                                        LocalTimeType.LOCAL_TIME_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_time"));
    }

    @Test
    public void primaryDataTypeError() {
        TableSchema tableSchema =
                schemaBuilder
                        .primaryKey(
                                PrimaryKey.of("pk", Arrays.asList("c_map", "c_array", "c_string")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                        tableSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> {
                    try {
                        paimonCatalog.createTable(
                                TablePath.of("default.default.default"), catalogTable, true);
                    } catch (Exception e) {
                        Assertions.assertTrue(
                                e.getMessage()
                                        .contains(
                                                PaimonConnectorErrorCode
                                                        .UNSUPPORTED_PRIMARY_DATATYPE
                                                        .getCode()));
                        throw e;
                    }
                });
    }

    @Test
    public void bucketKeyError() {
        TableSchema tableSchema =
                schemaBuilder
                        .primaryKey(PrimaryKey.of("pk", Arrays.asList("c_string", "c_bigint")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                        tableSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> {
                    try {
                        paimonCatalog.createTable(
                                TablePath.of("default.default.default"), catalogTable, false);
                    } catch (Exception e) {
                        Assertions.assertTrue(
                                e.getMessage()
                                        .contains(
                                                PaimonConnectorErrorCode
                                                        .WRITE_PROPS_BUCKET_KEY_ERROR
                                                        .getCode()));
                        throw e;
                    }
                });
    }

    @Test
    public void alterTableShouldRespectIgnoreIfNotExists() {
        Identifier identifier = Identifier.create(DATABASE_NAME, "missing_table");
        SchemaChange change = SchemaChange.addColumn("new_column", DataTypes.STRING());

        Assertions.assertThrows(
                TableNotExistException.class,
                () -> paimonCatalog.alterTable(identifier, change, false));
        Assertions.assertDoesNotThrow(() -> paimonCatalog.alterTable(identifier, change, true));

        Assertions.assertThrows(
                TableNotExistException.class,
                () ->
                        paimonCatalog.alterTable(
                                identifier, Collections.singletonList(change), false));
        Assertions.assertDoesNotThrow(
                () ->
                        paimonCatalog.alterTable(
                                identifier, Collections.singletonList(change), true));
    }

    @Test
    public void createDatabaseOnHiveCatalogShouldPassOwnerFromHadoopUserName() throws Exception {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("catalog_type", "hive");
        properties.put("catalog_uri", "thrift://localhost:9083");
        properties.put("database", "test_db");
        properties.put("table", "test_tbl");
        properties.put(
                "paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", " alice "));

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        org.apache.paimon.catalog.Catalog delegate = mock(org.apache.paimon.catalog.Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("test_db", "test_tbl"), true);

        verify(delegate)
                .createDatabase(
                        "test_db",
                        true,
                        Collections.singletonMap(
                                org.apache.paimon.catalog.Catalog.OWNER_PROP, "alice"));
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnHiveCatalogShouldReadOwnerFromHadoopConfPath(@TempDir Path tempDir)
            throws Exception {
        String coreSiteXml =
                "<configuration><property><name>hadoop_user_name</name><value>bob</value></property></configuration>";
        Files.write(tempDir.resolve("core-site.xml"), coreSiteXml.getBytes(StandardCharsets.UTF_8));

        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("catalog_type", "hive");
        properties.put("catalog_uri", "thrift://localhost:9083");
        properties.put("database", "test_db");
        properties.put("table", "test_tbl");
        properties.put("paimon.hadoop.conf-path", tempDir.toString());

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        org.apache.paimon.catalog.Catalog delegate = mock(org.apache.paimon.catalog.Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("test_db", "test_tbl"), false);

        verify(delegate)
                .createDatabase(
                        "test_db",
                        false,
                        Collections.singletonMap(
                                org.apache.paimon.catalog.Catalog.OWNER_PROP, "bob"));
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnHiveCatalogWithoutOwnerShouldNotPassProperties() throws Exception {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("catalog_type", "hive");
        properties.put("catalog_uri", "thrift://localhost:9083");
        properties.put("database", "test_db");
        properties.put("table", "test_tbl");
        properties.put("paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "   "));

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        org.apache.paimon.catalog.Catalog delegate = mock(org.apache.paimon.catalog.Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("test_db", "test_tbl"), true);

        verify(delegate).createDatabase("test_db", true);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    public void createDatabaseOnNonHiveCatalogShouldNotPassOwner() throws Exception {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("catalog_type", "filesystem");
        properties.put("database", "test_db");
        properties.put("table", "test_tbl");
        properties.put("paimon.hadoop.conf", Collections.singletonMap("hadoop_user_name", "alice"));

        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
        org.apache.paimon.catalog.Catalog delegate = mock(org.apache.paimon.catalog.Catalog.class);
        injectDelegateCatalog(catalog, delegate);

        catalog.createDatabase(TablePath.of("test_db", "test_tbl"), true);

        verify(delegate).createDatabase("test_db", true);
        verifyNoMoreInteractions(delegate);
    }

    private static void injectDelegateCatalog(
            PaimonCatalog paimonCatalog, org.apache.paimon.catalog.Catalog delegate)
            throws Exception {
        Field catalogField = PaimonCatalog.class.getDeclaredField("catalog");
        catalogField.setAccessible(true);
        catalogField.set(paimonCatalog, delegate);
    }

    @AfterEach
    public void after() {
        paimonCatalog.dropDatabase(TablePath.of(DATABASE_NAME, TABLE_NAME), false);
        paimonCatalog.close();
    }
}
