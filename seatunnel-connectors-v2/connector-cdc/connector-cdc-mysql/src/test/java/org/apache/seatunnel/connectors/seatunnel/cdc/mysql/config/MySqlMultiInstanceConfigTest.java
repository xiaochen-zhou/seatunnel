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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.MultiInstanceMySqlSource;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.MySqlIncrementalSourceFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class MySqlMultiInstanceConfigTest {

    private static OptionRule optionRule() {
        return new MySqlIncrementalSourceFactory().optionRule();
    }

    @Test
    public void testMultiInstanceSharedDefaultsPassValidation() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put(MySqlIncrementalSourceOptions.USERNAME.key(), "cdc_user");
        options.put(MySqlIncrementalSourceOptions.PASSWORD.key(), "secret");
        options.put(MySqlIncrementalSourceOptions.TABLE_PATTERN.key(), "order_db_.*\\.t_order_.*");
        options.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Arrays.asList(
                        instanceMap("shard-0", "jdbc:mysql://10.0.0.1:3306"),
                        instanceMap("shard-1", "jdbc:mysql://10.0.0.2:3306")));

        ReadonlyConfig config = ReadonlyConfig.fromMap(options);
        ConfigValidator.of(config).validate(optionRule());
        ConfigValidator.validateUnknownKeys(config, optionRule(), "MySQL-CDC");

        List<MySqlMultiInstanceConfig.InstanceSpec> specs =
                MySqlMultiInstanceConfig.resolve(config);
        Assertions.assertEquals(2, specs.size());
        Assertions.assertEquals("shard-0", specs.get(0).getInstanceId());
        Assertions.assertEquals("shard-1", specs.get(1).getInstanceId());
        Assertions.assertEquals(
                "jdbc:mysql://10.0.0.1:3306",
                specs.get(0).getConfig().get(MySqlIncrementalSourceOptions.URL));
        Assertions.assertEquals(
                "cdc_user", specs.get(1).getConfig().get(MySqlIncrementalSourceOptions.USERNAME));
        Assertions.assertNotEquals(
                specs.get(0)
                        .getConfig()
                        .get(SourceOptions.DEBEZIUM_PROPERTIES)
                        .get("database.server.name"),
                specs.get(1)
                        .getConfig()
                        .get(SourceOptions.DEBEZIUM_PROPERTIES)
                        .get("database.server.name"));
    }

    @Test
    public void testMultiInstancePerInstanceOverridesWork() {
        Map<String, Object> inst0 = new LinkedHashMap<>();
        inst0.put("id", "inst-a");
        inst0.put("url", "jdbc:mysql://10.0.0.1:3306");
        inst0.put("username", "user_a");
        inst0.put("password", "pass_a");
        inst0.put("table-names", Collections.singletonList("db_a.t_order"));
        inst0.put("server-id", "5400-5404");
        inst0.put("debezium", Collections.singletonMap("snapshot.locking.mode", "none"));

        Map<String, Object> inst1 = new LinkedHashMap<>();
        inst1.put(
                "id",
                "inst_a"); // sanitizes to same suffix as inst-a, index keeps server.name unique
        inst1.put("base-url", "jdbc:mysql://10.0.0.2:3306");
        inst1.put("username", "user_b");
        inst1.put("password", "pass_b");
        inst1.put("table-pattern", "db_b\\.t_order_.*");
        inst1.put("server-id", "5500-5504");

        Map<String, Object> options = new LinkedHashMap<>();
        options.put("table-pattern", "fallback\\..*");
        options.put("debezium", Collections.singletonMap("decimal.handling.mode", "string"));
        options.put(MySqlIncrementalSourceOptions.INSTANCES.key(), Arrays.asList(inst0, inst1));

        ReadonlyConfig config = ReadonlyConfig.fromMap(options);
        ConfigValidator.of(config).validate(optionRule());
        ConfigValidator.validateUnknownKeys(config, optionRule(), "MySQL-CDC");

        List<MySqlMultiInstanceConfig.InstanceSpec> specs =
                MySqlMultiInstanceConfig.resolve(config);
        // inst0 overrides table-names, so inherited table-pattern must be stripped
        Assertions.assertFalse(
                specs.get(0)
                        .getConfig()
                        .getOptional(MySqlIncrementalSourceOptions.TABLE_PATTERN)
                        .isPresent());
        Assertions.assertEquals(
                Collections.singletonList("db_a.t_order"),
                specs.get(0).getConfig().get(MySqlIncrementalSourceOptions.TABLE_NAMES));
        // Debezium maps are merged (root + per-instance)
        Map<String, String> dbz0 = specs.get(0).getConfig().get(SourceOptions.DEBEZIUM_PROPERTIES);
        Map<String, String> dbz1 = specs.get(1).getConfig().get(SourceOptions.DEBEZIUM_PROPERTIES);
        Assertions.assertEquals("string", dbz0.get("decimal.handling.mode"));
        Assertions.assertEquals("none", dbz0.get("snapshot.locking.mode"));
        Assertions.assertEquals("string", dbz1.get("decimal.handling.mode"));
        Assertions.assertNotEquals(
                dbz0.get("database.server.name"), dbz1.get("database.server.name"));
    }

    @Test
    public void testPerInstanceSpecificStartupOffsetAccepted() {
        Map<String, Object> inst0 = instanceMap("s0", "jdbc:mysql://10.0.0.1:3306");
        inst0.put("startup.specific-offset.file", "mysql-bin.000001");
        inst0.put("startup.specific-offset.pos", 120L);

        Map<String, Object> inst1 = instanceMap("s1", "jdbc:mysql://10.0.0.2:3306");
        inst1.put("startup.specific-offset.file", "mysql-bin.000009");
        inst1.put("startup.specific-offset.pos", 999L);

        Map<String, Object> options = new LinkedHashMap<>();
        options.put("username", "root");
        options.put("password", "pwd");
        options.put("table-pattern", "db\\..*");
        options.put("startup.mode", "specific");
        options.put(MySqlIncrementalSourceOptions.INSTANCES.key(), Arrays.asList(inst0, inst1));

        ConfigValidator.of(ReadonlyConfig.fromMap(options)).validate(optionRule());
    }

    @Test
    public void testRejectsUrlAndInstancesTogether() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("url", "jdbc:mysql://10.0.0.1:3306");
        options.put("username", "root");
        options.put("password", "pwd");
        options.put("table-pattern", "db\\..*");
        options.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Collections.singletonList(instanceMap("s0", "jdbc:mysql://10.0.0.1:3306")));

        Assertions.assertThrows(
                OptionValidationException.class,
                () -> ConfigValidator.of(ReadonlyConfig.fromMap(options)).validate(optionRule()));
    }

    @Test
    public void testRejectsEmptyInstancesAndDuplicateOrBlankIds() {
        Map<String, Object> empty = new LinkedHashMap<>();
        empty.put("username", "root");
        empty.put("password", "pwd");
        empty.put("table-pattern", "db\\..*");
        empty.put(MySqlIncrementalSourceOptions.INSTANCES.key(), Collections.emptyList());
        Assertions.assertThrows(
                OptionValidationException.class,
                () -> ConfigValidator.of(ReadonlyConfig.fromMap(empty)).validate(optionRule()));

        Map<String, Object> dup = new LinkedHashMap<>();
        dup.put("username", "root");
        dup.put("password", "pwd");
        dup.put("table-pattern", "db\\..*");
        dup.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Arrays.asList(
                        instanceMap("same", "jdbc:mysql://10.0.0.1:3306"),
                        instanceMap("same", "jdbc:mysql://10.0.0.2:3306")));
        OptionValidationException dupErr =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(ReadonlyConfig.fromMap(dup))
                                        .validate(optionRule()));
        Assertions.assertTrue(dupErr.getMessage().contains("Duplicate instance id 'same'"));

        Map<String, Object> blank = new LinkedHashMap<>();
        blank.put("username", "root");
        blank.put("password", "pwd");
        blank.put("table-pattern", "db\\..*");
        blank.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Collections.singletonList(instanceMap("  ", "jdbc:mysql://10.0.0.1:3306")));
        Assertions.assertThrows(
                OptionValidationException.class,
                () -> ConfigValidator.of(ReadonlyConfig.fromMap(blank)).validate(optionRule()));
    }

    @Test
    public void testDefaultInstanceIdsGeneratedWhenOmitted() {
        Map<String, Object> inst0 = new HashMap<>();
        inst0.put("url", "jdbc:mysql://10.0.0.1:3306");
        Map<String, Object> inst1 = new HashMap<>();
        inst1.put("url", "jdbc:mysql://10.0.0.2:3306");

        Map<String, Object> options = new LinkedHashMap<>();
        options.put("username", "root");
        options.put("password", "pwd");
        options.put("table-pattern", "db\\..*");
        options.put(MySqlIncrementalSourceOptions.INSTANCES.key(), Arrays.asList(inst0, inst1));

        List<MySqlMultiInstanceConfig.InstanceSpec> specs =
                MySqlMultiInstanceConfig.resolve(ReadonlyConfig.fromMap(options));
        Assertions.assertEquals("instance-0", specs.get(0).getInstanceId());
        Assertions.assertEquals("instance-1", specs.get(1).getInstanceId());
    }

    @Test
    public void testRejectsSchemaChangesEnabledTopLevelOrPerInstance() {
        Map<String, Object> topLevel = new LinkedHashMap<>();
        topLevel.put("username", "root");
        topLevel.put("password", "pwd");
        topLevel.put("table-pattern", "db\\..*");
        topLevel.put("schema-changes.enabled", true);
        topLevel.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Collections.singletonList(instanceMap("s0", "jdbc:mysql://10.0.0.1:3306")));

        OptionValidationException topErr =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(ReadonlyConfig.fromMap(topLevel))
                                        .validate(optionRule()));
        Assertions.assertTrue(topErr.getMessage().contains("schema-changes.enabled = true"));

        Map<String, Object> instWithDbzDdl = instanceMap("s0", "jdbc:mysql://10.0.0.1:3306");
        instWithDbzDdl.put("debezium", Collections.singletonMap("include.schema.changes", "true"));
        Map<String, Object> perInst = new LinkedHashMap<>();
        perInst.put("username", "root");
        perInst.put("password", "pwd");
        perInst.put("table-pattern", "db\\..*");
        perInst.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Collections.singletonList(instWithDbzDdl));

        OptionValidationException instErr =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(ReadonlyConfig.fromMap(perInst))
                                        .validate(optionRule()));
        Assertions.assertTrue(instErr.getMessage().contains("instance 's0'"));
    }

    @Test
    public void testRejectsTopLevelSpecificOffsetsAndUnknownInstanceKey() {
        Map<String, Object> topSpecific = new LinkedHashMap<>();
        topSpecific.put("username", "root");
        topSpecific.put("password", "pwd");
        topSpecific.put("table-pattern", "db\\..*");
        topSpecific.put("startup.mode", "specific");
        topSpecific.put("startup.specific-offset.file", "mysql-bin.000001");
        topSpecific.put("startup.specific-offset.pos", 10L);
        topSpecific.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(),
                Collections.singletonList(instanceMap("s0", "jdbc:mysql://10.0.0.1:3306")));

        OptionValidationException specificErr =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(ReadonlyConfig.fromMap(topSpecific))
                                        .validate(optionRule()));
        Assertions.assertTrue(
                specificErr.getMessage().contains("cannot be shared across multiple physical"));

        Map<String, Object> badInst = instanceMap("s0", "jdbc:mysql://10.0.0.1:3306");
        badInst.put("non_existent_option", "abc");
        Map<String, Object> withBadKey = new LinkedHashMap<>();
        withBadKey.put("username", "root");
        withBadKey.put("password", "pwd");
        withBadKey.put("table-pattern", "db\\..*");
        withBadKey.put(
                MySqlIncrementalSourceOptions.INSTANCES.key(), Collections.singletonList(badInst));

        OptionValidationException keyErr =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(ReadonlyConfig.fromMap(withBadKey))
                                        .validate(optionRule()));
        Assertions.assertTrue(keyErr.getMessage().contains("non_existent_option"));
    }

    @Test
    public void testSingleInstanceStillRequiresCredentialsAndTableFilter() {
        Map<String, Object> missingPassword = new HashMap<>();
        missingPassword.put("url", "jdbc:mysql://10.0.0.1:3306");
        missingPassword.put("username", "root");
        missingPassword.put("table-pattern", "db\\..*");
        Assertions.assertThrows(
                OptionValidationException.class,
                () ->
                        ConfigValidator.of(ReadonlyConfig.fromMap(missingPassword))
                                .validate(optionRule()));

        Map<String, Object> bothTableOptions = new HashMap<>();
        bothTableOptions.put("url", "jdbc:mysql://10.0.0.1:3306");
        bothTableOptions.put("username", "root");
        bothTableOptions.put("password", "pwd");
        bothTableOptions.put("table-pattern", "db\\..*");
        bothTableOptions.put("table-names", Collections.singletonList("db.t1"));
        Assertions.assertThrows(
                OptionValidationException.class,
                () ->
                        ConfigValidator.of(ReadonlyConfig.fromMap(bothTableOptions))
                                .validate(optionRule()));
    }

    @Test
    public void testUnifyCatalogTablesDeduplicatesIdenticalAndRejectsMismatched() {
        CatalogTable t0 = catalogTable("order_db", "t_order", BasicType.LONG_TYPE);
        CatalogTable t1Same = catalogTable("order_db", "t_order", BasicType.LONG_TYPE);
        CatalogTable t2Other = catalogTable("order_db_2", "t_order", BasicType.LONG_TYPE);

        Map<String, List<CatalogTable>> sameSchema = new LinkedHashMap<>();
        sameSchema.put("inst0", Collections.singletonList(t0));
        sameSchema.put("inst1", Arrays.asList(t1Same, t2Other));

        List<CatalogTable> unified = MultiInstanceMySqlSource.unifyCatalogTables(sameSchema);
        Assertions.assertEquals(2, unified.size());
        Assertions.assertEquals(TablePath.of("order_db.t_order"), unified.get(0).getTablePath());
        Assertions.assertEquals(TablePath.of("order_db_2.t_order"), unified.get(1).getTablePath());

        CatalogTable t1Mismatched = catalogTable("order_db", "t_order", BasicType.STRING_TYPE);
        Map<String, List<CatalogTable>> mismatch = new LinkedHashMap<>();
        mismatch.put("inst0", Collections.singletonList(t0));
        mismatch.put("inst1", Collections.singletonList(t1Mismatched));

        IllegalArgumentException err =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> MultiInstanceMySqlSource.unifyCatalogTables(mismatch));
        Assertions.assertTrue(
                err.getMessage().contains("order_db.t_order")
                        && err.getMessage().contains("inst0")
                        && err.getMessage().contains("inst1"));
    }

    @Test
    public void testDatabasePatternAcceptedTopLevelAndPerInstance() {
        Map<String, Object> inst0 = instanceMap("s0", "jdbc:mysql://10.0.0.1:3306");
        Map<String, Object> inst1 = instanceMap("s1", "jdbc:mysql://10.0.0.2:3306");
        inst1.put(MySqlIncrementalSourceOptions.DATABASE_PATTERN.key(), "^custom_db_1$");

        Map<String, Object> multi = new LinkedHashMap<>();
        multi.put(MySqlIncrementalSourceOptions.USERNAME.key(), "cdc_user");
        multi.put(MySqlIncrementalSourceOptions.PASSWORD.key(), "secret");
        multi.put(
                MySqlIncrementalSourceOptions.DATABASE_PATTERN.key(),
                "^(?i)tc_helix_chan_trade(_?[0-9]+)?$");
        multi.put(
                MySqlIncrementalSourceOptions.TABLE_PATTERN.key(),
                "^(?i)tc_helix_chan_trade(_?[0-9]+)?\\.TChanTransaction(_?[0-9]+)?$");
        multi.put("dag-parsing.mode", "SHARDING");
        multi.put(MySqlIncrementalSourceOptions.INSTANCES.key(), Arrays.asList(inst0, inst1));

        ReadonlyConfig root = ReadonlyConfig.fromMap(multi);
        ConfigValidator.of(root).validate(optionRule());
        ConfigValidator.validateUnknownKeys(root, optionRule(), "MySQL-CDC");

        List<MySqlMultiInstanceConfig.InstanceSpec> specs = MySqlMultiInstanceConfig.resolve(root);
        Assertions.assertEquals(2, specs.size());
        Assertions.assertEquals(
                "^(?i)tc_helix_chan_trade(_?[0-9]+)?$",
                specs.get(0).getConfig().get(MySqlIncrementalSourceOptions.DATABASE_PATTERN));
        Assertions.assertEquals(
                "^custom_db_1$",
                specs.get(1).getConfig().get(MySqlIncrementalSourceOptions.DATABASE_PATTERN));

        Map<String, Object> single = new LinkedHashMap<>();
        single.put(MySqlIncrementalSourceOptions.URL.key(), "jdbc:mysql://10.0.0.1:3306");
        single.put(MySqlIncrementalSourceOptions.USERNAME.key(), "cdc_user");
        single.put(MySqlIncrementalSourceOptions.PASSWORD.key(), "secret");
        single.put(MySqlIncrementalSourceOptions.DATABASE_PATTERN.key(), "^order_db(_?[0-9]+)?$");
        single.put(MySqlIncrementalSourceOptions.TABLE_PATTERN.key(), "^order_db(_?[0-9]+)?\\.t$");
        ReadonlyConfig singleCfg = ReadonlyConfig.fromMap(single);
        ConfigValidator.of(singleCfg).validate(optionRule());
        ConfigValidator.validateUnknownKeys(singleCfg, optionRule(), "MySQL-CDC");
    }

    private static Map<String, Object> instanceMap(String id, String url) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("url", url);
        return m;
    }

    private static CatalogTable catalogTable(
            String db,
            String table,
            org.apache.seatunnel.api.table.type.SeaTunnelDataType<?> colType) {
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", colType, (Long) null, false, null, null))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("mysql", db, table),
                schema,
                Collections.emptyMap(),
                Collections.emptyList(),
                null,
                "mysql",
                MultiInstanceMySqlSource.buildMetadataSchema());
    }
}
