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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.shade.com.google.common.collect.Sets;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportCoordinate;
import org.apache.seatunnel.api.source.SupportParallelism;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.MetadataColumn;
import org.apache.seatunnel.api.table.catalog.MetadataSchema;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.CommonOptions;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.JdbcSourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.HybridSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SnapshotOnlySplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.HybridPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.SnapshotPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceSplitReader;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.utils.CatalogTableUtils;
import org.apache.seatunnel.connectors.cdc.debezium.ConnectTableChangeSerializer;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.cdc.debezium.DeserializeFormat;
import org.apache.seatunnel.connectors.cdc.debezium.row.DebeziumJsonDeserializeSchema;
import org.apache.seatunnel.connectors.cdc.debezium.row.SeaTunnelRowDebeziumDeserializeSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.InstanceScopedSplitReader;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceMySqlEnumerator;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceMySqlReader;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstancePendingSplitsState;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceRecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.PerInstanceFetcherManager;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffsetFactory;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcCommonOptions;
import org.apache.seatunnel.format.compatible.debezium.json.CompatibleDebeziumJsonDeserializationSchema;

import org.apache.kafka.connect.data.Struct;

import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.sql.DriverManager;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Single {@link SeaTunnelSource} that reads snapshot and binlog change streams from multiple
 * physical MySQL instances concurrently inside one Zeta pipeline.
 *
 * <p>Keeping all physical instances inside one source preserves a single pipeline and a single
 * downstream committer (preventing Zeta union-pipeline splitting and transactional sink commit
 * conflicts such as Paimon {@code commitUser} collisions).
 */
@Slf4j
public class MultiInstanceMySqlSource<T>
        implements SeaTunnelSource<T, MultiInstanceSourceSplit, MultiInstancePendingSplitsState>,
                SupportParallelism,
                SupportCoordinate {

    private static final long serialVersionUID = 1L;
    private static final String MYSQL_DRIVER_CLASS = "com.mysql.cj.jdbc.Driver";

    static {
        DriverManager.getDrivers();
    }

    private final ReadonlyConfig rootConfig;
    private final List<CatalogTable> catalogTables;
    private final LinkedHashMap<String, InstanceContext<T>> instances;

    public MultiInstanceMySqlSource(
            ReadonlyConfig rootConfig,
            LinkedHashMap<String, ReadonlyConfig> instanceConfigs,
            LinkedHashMap<String, List<CatalogTable>> perInstanceCatalogTables) {
        this.rootConfig = rootConfig;
        this.instances = new LinkedHashMap<>();
        LinkedHashMap<String, List<CatalogTable>> enrichedPerInstanceTables = new LinkedHashMap<>();

        for (Map.Entry<String, ReadonlyConfig> entry : instanceConfigs.entrySet()) {
            String instanceId = entry.getKey();
            ReadonlyConfig instanceConfig = entry.getValue();
            List<CatalogTable> rawTables = perInstanceCatalogTables.get(instanceId);
            if (rawTables == null || rawTables.isEmpty()) {
                throw new IllegalArgumentException(
                        String.format(
                                "No tables discovered for MySQL-CDC instance '%s'.", instanceId));
            }
            List<CatalogTable> enrichedTables = attachMetadataColumns(instanceConfig, rawTables);
            enrichedPerInstanceTables.put(instanceId, enrichedTables);
            instances.put(
                    instanceId, buildInstanceContext(instanceId, instanceConfig, enrichedTables));
        }

        this.catalogTables = unifyCatalogTables(enrichedPerInstanceTables);
    }

    /** Package-private constructor for unit tests with pre-built mock {@link InstanceContext}s. */
    MultiInstanceMySqlSource(
            ReadonlyConfig rootConfig,
            List<CatalogTable> unifiedCatalogTables,
            LinkedHashMap<String, InstanceContext<T>> instances) {
        this.rootConfig = rootConfig;
        this.catalogTables = new ArrayList<>(unifiedCatalogTables);
        this.instances = new LinkedHashMap<>(instances);
    }

    /**
     * Merges tables discovered across physical instances into a deduplicated list for downstream
     * schema planning. When multiple physical instances expose the same {@code database.table},
     * verifies that their {@link org.apache.seatunnel.api.table.type.SeaTunnelRowType}s match.
     */
    public static List<CatalogTable> unifyCatalogTables(
            Map<String, List<CatalogTable>> perInstanceTables) {
        LinkedHashMap<TablePath, CatalogTable> unified = new LinkedHashMap<>();
        Map<TablePath, String> firstSeenInstance = new HashMap<>();

        for (Map.Entry<String, List<CatalogTable>> entry : perInstanceTables.entrySet()) {
            String instanceId = entry.getKey();
            for (CatalogTable table : entry.getValue()) {
                TablePath path = table.getTablePath();
                CatalogTable existing = unified.get(path);
                if (existing == null) {
                    unified.put(path, table);
                    firstSeenInstance.put(path, instanceId);
                } else if (!existing.getSeaTunnelRowType().equals(table.getSeaTunnelRowType())) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Table '%s' has mismatched schemas between MySQL instance '%s' (%s) "
                                            + "and instance '%s' (%s). Tables with the same database.table "
                                            + "name across physical instances must share an identical schema.",
                                    path.getFullName(),
                                    firstSeenInstance.get(path),
                                    existing.getSeaTunnelRowType(),
                                    instanceId,
                                    table.getSeaTunnelRowType()));
                }
            }
        }
        if (unified.isEmpty()) {
            throw new IllegalArgumentException(
                    "No tables discovered across configured MySQL-CDC instances.");
        }
        return new ArrayList<>(unified.values());
    }

    private static List<CatalogTable> attachMetadataColumns(
            ReadonlyConfig config, List<CatalogTable> tables) {
        if (!DeserializeFormat.DEFAULT.equals(config.get(JdbcSourceOptions.FORMAT))) {
            return tables;
        }
        MetadataSchema metadataSchema = buildMetadataSchema();
        return tables.stream()
                .map(table -> CatalogTable.withMetadata(table, metadataSchema))
                .collect(Collectors.toList());
    }

    public static MetadataSchema buildMetadataSchema() {
        List<Column> metadata = new ArrayList<>();
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.EVENT_TIME.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.DELAY.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.BINLOG_FILE.getName(),
                        BasicType.STRING_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.BINLOG_POS.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.BINLOG_ROW.getName(),
                        BasicType.INT_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.GTID.getName(),
                        BasicType.STRING_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        CommonOptions.SOURCE_TIMESTAMP.getName(),
                        BasicType.LONG_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        metadata.add(
                MetadataColumn.of(
                        MySqlIncrementalSourceOptions.INSTANCE_ID_METADATA_KEY,
                        BasicType.STRING_TYPE,
                        (Long) null,
                        true,
                        null,
                        null));
        return MetadataSchema.builder().columns(metadata).build();
    }

    @SuppressWarnings("unchecked")
    private InstanceContext<T> buildInstanceContext(
            String instanceId, ReadonlyConfig config, List<CatalogTable> instanceCatalogTables) {
        StartupConfig startupConfig = MySqlIncrementalSource.createStartupConfig(config);
        StopConfig stopConfig =
                new StopConfig(
                        config.get(MySqlIncrementalSourceOptions.STOP_MODE),
                        config.get(SourceOptions.STOP_SPECIFIC_OFFSET_FILE),
                        config.get(SourceOptions.STOP_SPECIFIC_OFFSET_POS),
                        config.get(SourceOptions.STOP_TIMESTAMP));
        int incrementalParallelism = config.get(SourceOptions.INCREMENTAL_PARALLELISM);
        MySqlSourceConfigFactory configFactory =
                createSourceConfigFactory(config, startupConfig, stopConfig);
        MySqlDialect dialect = new MySqlDialect(configFactory, instanceCatalogTables);
        OffsetFactory offsetFactory = new BinlogOffsetFactory(configFactory, dialect);
        DebeziumDeserializationSchema<T> deserializer =
                createDeserializationSchema(config, instanceCatalogTables, configFactory, dialect);
        return new InstanceContext<>(
                instanceId,
                config,
                instanceCatalogTables,
                startupConfig,
                stopConfig,
                incrementalParallelism,
                configFactory,
                dialect,
                offsetFactory,
                deserializer);
    }

    private static MySqlSourceConfigFactory createSourceConfigFactory(
            ReadonlyConfig config, StartupConfig startupConfig, StopConfig stopConfig) {
        MySqlSourceConfigFactory configFactory = new MySqlSourceConfigFactory();
        configFactory.serverId(config.get(JdbcSourceOptions.SERVER_ID));
        configFactory.fromReadonlyConfig(config);
        Properties dbzProperties = new Properties();
        config.getOptional(JdbcSourceOptions.DEBEZIUM_PROPERTIES).ifPresent(dbzProperties::putAll);
        dbzProperties.setProperty(
                "int_type_narrowing",
                String.valueOf(config.get(JdbcCommonOptions.INT_TYPE_NARROWING)));
        // Schema change propagation is explicitly disabled in multi-instance mode.
        dbzProperties.setProperty(MySqlSourceConfigFactory.SCHEMA_CHANGE_KEY, "false");
        configFactory.schemaChangeEnabled(false);
        configFactory.debeziumProperties(dbzProperties);
        JdbcUrlUtil.UrlInfo urlInfo = JdbcUrlUtil.getUrlInfo(config.get(JdbcCommonOptions.URL));
        configFactory.originUrl(urlInfo.getOrigin());
        configFactory.hostname(urlInfo.getHost());
        configFactory.port(urlInfo.getPort());
        configFactory.startupOptions(startupConfig);
        configFactory.stopOptions(stopConfig);
        return configFactory;
    }

    @SuppressWarnings("unchecked")
    private DebeziumDeserializationSchema<T> createDeserializationSchema(
            ReadonlyConfig config,
            List<CatalogTable> instanceCatalogTables,
            MySqlSourceConfigFactory configFactory,
            MySqlDialect dialect) {
        Map<TableId, Struct> tableIdTableChangeMap = loadTableChanges(configFactory, dialect);
        if (DeserializeFormat.COMPATIBLE_DEBEZIUM_JSON.equals(
                config.get(JdbcSourceOptions.FORMAT))) {
            return (DebeziumDeserializationSchema<T>)
                    new DebeziumJsonDeserializeSchema(
                            config.get(JdbcSourceOptions.DEBEZIUM_PROPERTIES),
                            tableIdTableChangeMap);
        }
        String zoneId = config.get(JdbcSourceOptions.SERVER_TIME_ZONE);
        return (DebeziumDeserializationSchema<T>)
                SeaTunnelRowDebeziumDeserializeSchema.builder()
                        .setTables(instanceCatalogTables)
                        .setServerTimeZone(ZoneId.of(zoneId))
                        .setTableIdTableChangeMap(tableIdTableChangeMap)
                        // Schema changes are disabled across physical instances.
                        .setSchemaChangeResolver(null)
                        .build();
    }

    private static Map<TableId, Struct> loadTableChanges(
            MySqlSourceConfigFactory configFactory, MySqlDialect dialect) {
        JdbcSourceConfig jdbcSourceConfig = configFactory.create(0);
        List<TableId> discoverTables = dialect.discoverDataCollections(jdbcSourceConfig);
        ConnectTableChangeSerializer serializer = new ConnectTableChangeSerializer();
        try (JdbcConnection jdbcConnection = dialect.openJdbcConnection(jdbcSourceConfig)) {
            return discoverTables.stream()
                    .collect(
                            Collectors.toMap(
                                    Function.identity(),
                                    tableId -> {
                                        TableChanges tableChanges = new TableChanges();
                                        tableChanges.create(
                                                dialect.queryTableSchema(jdbcConnection, tableId)
                                                        .getTable());
                                        return serializer.serialize(tableChanges).get(0);
                                    }));
        } catch (Exception e) {
            throw new SeaTunnelException(e);
        }
    }

    @Override
    public String getPluginName() {
        return MySqlIncrementalSource.IDENTIFIER;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        if (DeserializeFormat.COMPATIBLE_DEBEZIUM_JSON.equals(
                rootConfig.get(JdbcSourceOptions.FORMAT))) {
            return Collections.singletonList(
                    CatalogTableUtil.getCatalogTable(
                            "schema",
                            "default",
                            "default",
                            "default",
                            CompatibleDebeziumJsonDeserializationSchema.DEBEZIUM_DATA_ROW_TYPE));
        }
        return catalogTables;
    }

    @Override
    public Boundedness getBoundedness() {
        for (InstanceContext<T> instance : instances.values()) {
            boolean bounded =
                    instance.getStopConfig().getStopMode() != StopMode.NEVER
                            || instance.getStartupConfig().getStartupMode()
                                    == StartupMode.SNAPSHOT_ONLY;
            if (!bounded) {
                return Boundedness.UNBOUNDED;
            }
        }
        return Boundedness.BOUNDED;
    }

    @Override
    public SourceReader<T, MultiInstanceSourceSplit> createReader(
            SourceReader.Context readerContext) throws Exception {
        loadMysqlDriver();
        int subtaskId = readerContext.getIndexOfSubtask();

        Map<String, MultiInstanceMySqlReader.InstanceReaderRuntime<T>> runtimes =
                new LinkedHashMap<>();
        Map<String, DebeziumDeserializationSchema<T>> deserializers = new LinkedHashMap<>();
        Map<String, OffsetFactory> offsetFactories = new LinkedHashMap<>();

        for (Map.Entry<String, InstanceContext<T>> entry : instances.entrySet()) {
            String instanceId = entry.getKey();
            InstanceContext<T> ctx = entry.getValue();
            JdbcSourceConfig sourceConfig = ctx.getConfigFactory().create(subtaskId);
            runtimes.put(
                    instanceId,
                    new MultiInstanceMySqlReader.InstanceReaderRuntime<>(
                            sourceConfig, ctx.getDialect(), ctx.getDeserializationSchema()));
            deserializers.put(instanceId, ctx.getDeserializationSchema());
            offsetFactories.put(instanceId, ctx.getOffsetFactory());
        }

        int queueCapacity = Math.max(4, instances.size() * 2);
        BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue =
                new LinkedBlockingQueue<>(queueCapacity);

        PerInstanceFetcherManager fetcherManager =
                new PerInstanceFetcherManager(
                        elementsQueue,
                        (instanceId, fetcherOrdinal) -> {
                            InstanceContext<T> ctx = instances.get(instanceId);
                            if (ctx == null) {
                                throw new IllegalStateException(
                                        "No MySQL instance configured for id '" + instanceId + "'");
                            }
                            // Offset subtaskId only when a second concurrent fetcher is spawned for
                            // the same instance on the same subtask (incremental.parallelism >
                            // parallelism) so explicit server-id ranges do not collide.
                            int effectiveSubtask =
                                    fetcherOrdinal == 0
                                            ? subtaskId
                                            : subtaskId + fetcherOrdinal * 1024;
                            JdbcSourceConfig fetcherConfig =
                                    ctx.getConfigFactory().create(effectiveSubtask);
                            IncrementalSourceSplitReader<JdbcSourceConfig> delegateReader =
                                    new IncrementalSourceSplitReader<>(
                                            subtaskId, ctx.getDialect(), fetcherConfig, null);
                            return new InstanceScopedSplitReader(instanceId, delegateReader);
                        });

        MultiInstanceRecordEmitter<T> emitter =
                new MultiInstanceRecordEmitter<>(deserializers, offsetFactories, readerContext);

        return new MultiInstanceMySqlReader<>(
                runtimes,
                elementsQueue,
                fetcherManager,
                emitter,
                new SourceReaderOptions(rootConfig),
                readerContext);
    }

    @Override
    public SourceSplitEnumerator<MultiInstanceSourceSplit, MultiInstancePendingSplitsState>
            createEnumerator(
                    SourceSplitEnumerator.Context<MultiInstanceSourceSplit> enumeratorContext)
                    throws Exception {
        loadMysqlDriver();
        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        int parallelism = enumeratorContext.currentParallelism();
        for (Map.Entry<String, InstanceContext<T>> entry : instances.entrySet()) {
            assigners.put(entry.getKey(), createFreshAssigner(entry.getValue(), parallelism));
        }
        return new MultiInstanceMySqlEnumerator(enumeratorContext, assigners);
    }

    @Override
    public SourceSplitEnumerator<MultiInstanceSourceSplit, MultiInstancePendingSplitsState>
            restoreEnumerator(
                    SourceSplitEnumerator.Context<MultiInstanceSourceSplit> enumeratorContext,
                    MultiInstancePendingSplitsState checkpointState)
                    throws Exception {
        loadMysqlDriver();
        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        Set<String> preCompletedSnapshotInstances = new HashSet<>();
        int parallelism = enumeratorContext.currentParallelism();
        Map<String, PendingSplitsState> savedStates =
                checkpointState == null
                        ? Collections.emptyMap()
                        : checkpointState.getInstanceStates();

        for (Map.Entry<String, InstanceContext<T>> entry : instances.entrySet()) {
            String instanceId = entry.getKey();
            InstanceContext<T> ctx = entry.getValue();
            PendingSplitsState savedState = savedStates.get(instanceId);
            if (savedState == null) {
                log.info(
                        "MySQL instance '{}' not present in restored checkpoint state; "
                                + "initializing a fresh split assigner for newly added instance.",
                        instanceId);
                assigners.put(instanceId, createFreshAssigner(ctx, parallelism));
            } else {
                assigners.put(
                        instanceId,
                        restoreAssigner(
                                ctx, parallelism, savedState, preCompletedSnapshotInstances));
            }
        }
        return new MultiInstanceMySqlEnumerator(
                enumeratorContext, assigners, preCompletedSnapshotInstances);
    }

    private SplitAssigner createFreshAssigner(InstanceContext<T> ctx, int parallelism) {
        JdbcSourceConfig sourceConfig = ctx.getConfigFactory().create(0);
        DataSourceDialect<JdbcSourceConfig> dialect = ctx.getDialect();
        List<TableId> remainingTables = dialect.discoverDataCollections(sourceConfig);
        SplitAssigner.Context<JdbcSourceConfig> assignerContext =
                new SplitAssigner.Context<>(
                        sourceConfig,
                        new HashSet<>(remainingTables),
                        new HashMap<>(),
                        new HashMap<>());

        StartupMode startupMode = sourceConfig.getStartupConfig().getStartupMode();
        if (startupMode == StartupMode.INITIAL || startupMode == StartupMode.SNAPSHOT_ONLY) {
            try {
                boolean isTableIdCaseSensitive =
                        dialect.isDataCollectionIdCaseSensitive(sourceConfig);
                if (startupMode == StartupMode.SNAPSHOT_ONLY) {
                    return new SnapshotOnlySplitAssigner<>(
                            assignerContext,
                            parallelism,
                            remainingTables,
                            isTableIdCaseSensitive,
                            dialect);
                }
                return new HybridSplitAssigner<>(
                        assignerContext,
                        parallelism,
                        ctx.getIncrementalParallelism(),
                        remainingTables,
                        isTableIdCaseSensitive,
                        dialect,
                        ctx.getOffsetFactory());
            } catch (Exception e) {
                throw new RuntimeException(
                        String.format(
                                "Failed to discover captured tables for MySQL instance '%s'",
                                ctx.getInstanceId()),
                        e);
            }
        }
        return new IncrementalSplitAssigner<>(
                assignerContext, ctx.getIncrementalParallelism(), ctx.getOffsetFactory());
    }

    private SplitAssigner restoreAssigner(
            InstanceContext<T> ctx,
            int parallelism,
            PendingSplitsState checkpointState,
            Set<String> preCompletedSnapshotInstances) {
        JdbcSourceConfig sourceConfig = ctx.getConfigFactory().create(0);
        DataSourceDialect<JdbcSourceConfig> dialect = ctx.getDialect();
        StartupMode startupMode = sourceConfig.getStartupConfig().getStartupMode();
        validateRestoredState(ctx.getInstanceId(), startupMode, checkpointState);

        if (checkpointState instanceof SnapshotPhaseState) {
            SnapshotPhaseState snapshotState = (SnapshotPhaseState) checkpointState;
            Set<TableId> capturedTables = getCheckpointCapturedTables(snapshotState);
            checkUnfinishedTablesAreConfigured(ctx, snapshotState);
            SplitAssigner.Context<JdbcSourceConfig> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig,
                            capturedTables,
                            snapshotState.getAssignedSplits(),
                            snapshotState.getSplitCompletedOffsets());
            return new SnapshotOnlySplitAssigner<>(
                    assignerContext, parallelism, snapshotState, dialect);
        }
        if (checkpointState instanceof HybridPendingSplitsState) {
            Set<TableId> capturedTables =
                    new HashSet<>(dialect.discoverDataCollections(sourceConfig));
            HybridPendingSplitsState hybridState =
                    reconcileHybridState(
                            capturedTables, (HybridPendingSplitsState) checkpointState);
            SnapshotPhaseState snapshotState = hybridState.getSnapshotPhaseState();
            if (snapshotState.isAssignerCompleted()) {
                preCompletedSnapshotInstances.add(ctx.getInstanceId());
            }
            SplitAssigner.Context<JdbcSourceConfig> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig,
                            capturedTables,
                            snapshotState.getAssignedSplits(),
                            snapshotState.getSplitCompletedOffsets());
            return new HybridSplitAssigner<>(
                    assignerContext,
                    parallelism,
                    ctx.getIncrementalParallelism(),
                    hybridState,
                    dialect,
                    ctx.getOffsetFactory());
        }
        if (checkpointState instanceof IncrementalPhaseState) {
            Set<TableId> capturedTables =
                    new HashSet<>(dialect.discoverDataCollections(sourceConfig));
            SplitAssigner.Context<JdbcSourceConfig> assignerContext =
                    new SplitAssigner.Context<>(
                            sourceConfig, capturedTables, new HashMap<>(), new HashMap<>());
            return new IncrementalSplitAssigner<>(
                    assignerContext,
                    ctx.getIncrementalParallelism(),
                    ctx.getOffsetFactory(),
                    (IncrementalPhaseState) checkpointState);
        }
        throw new UnsupportedOperationException(
                String.format(
                        "Unsupported restored PendingSplitsState for instance '%s': %s",
                        ctx.getInstanceId(), checkpointState));
    }

    private static void validateRestoredState(
            String instanceId, StartupMode startupMode, PendingSplitsState checkpointState) {
        boolean snapshotOnlyMode = startupMode == StartupMode.SNAPSHOT_ONLY;
        boolean snapshotOnlyState = checkpointState instanceof SnapshotPhaseState;
        if (snapshotOnlyMode != snapshotOnlyState) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot restore startup mode '%s' for instance '%s' from checkpoint state '%s'. "
                                    + "Changing startup.mode across a restore is not supported.",
                            startupMode, instanceId, checkpointState.getClass().getSimpleName()));
        }
    }

    private void checkUnfinishedTablesAreConfigured(
            InstanceContext<T> ctx, SnapshotPhaseState snapshotState) {
        List<CatalogTable> instanceTables = ctx.getCatalogTables();
        if (instanceTables == null || instanceTables.isEmpty()) {
            return;
        }
        Set<TableId> configuredTables = CatalogTableUtils.convertTables(instanceTables).keySet();
        Set<TableId> unfinishedTables = new HashSet<>(snapshotState.getRemainingTables());
        snapshotState.getRemainingSplits().stream()
                .map(SnapshotSplit::getTableId)
                .forEach(unfinishedTables::add);
        snapshotState.getAssignedSplits().values().stream()
                .filter(
                        split ->
                                !snapshotState
                                        .getSplitCompletedOffsets()
                                        .containsKey(split.splitId()))
                .map(SnapshotSplit::getTableId)
                .forEach(unfinishedTables::add);

        List<String> unconfiguredTables =
                unfinishedTables.stream()
                        .filter(tableId -> !configuredTables.contains(tableId))
                        .map(TableId::toString)
                        .sorted()
                        .collect(Collectors.toList());
        if (!unconfiguredTables.isEmpty()) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot restore snapshot-only instance '%s': checkpoint has unread data of "
                                    + "tables not in current configuration: %s.",
                            ctx.getInstanceId(), unconfiguredTables));
        }
    }

    private static Set<TableId> getCheckpointCapturedTables(SnapshotPhaseState snapshotState) {
        Set<TableId> tables = new HashSet<>(snapshotState.getAlreadyProcessedTables());
        tables.addAll(snapshotState.getRemainingTables());
        snapshotState.getRemainingSplits().stream()
                .map(SnapshotSplit::getTableId)
                .forEach(tables::add);
        snapshotState.getAssignedSplits().values().stream()
                .map(SnapshotSplit::getTableId)
                .forEach(tables::add);
        return tables;
    }

    private static HybridPendingSplitsState reconcileHybridState(
            Set<TableId> capturedTables, HybridPendingSplitsState checkpointState) {
        SnapshotPhaseState snapshotState = checkpointState.getSnapshotPhaseState();
        Set<TableId> checkpointCapturedTables = getCheckpointCapturedTables(snapshotState);
        Set<TableId> newTables = Sets.difference(capturedTables, checkpointCapturedTables);
        Set<TableId> deletedTables = Sets.difference(checkpointCapturedTables, capturedTables);

        snapshotState.getRemainingTables().addAll(newTables);
        snapshotState.getRemainingTables().removeAll(deletedTables);
        snapshotState.getAlreadyProcessedTables().removeAll(deletedTables);

        Set<String> deletedSplitIds = new HashSet<>();
        Iterator<SnapshotSplit> it = snapshotState.getRemainingSplits().iterator();
        while (it.hasNext()) {
            SnapshotSplit split = it.next();
            if (deletedTables.contains(split.getTableId())) {
                it.remove();
                deletedSplitIds.add(split.splitId());
            }
        }
        for (Map.Entry<String, SnapshotSplit> entry :
                snapshotState.getAssignedSplits().entrySet()) {
            if (deletedTables.contains(entry.getValue().getTableId())) {
                deletedSplitIds.add(entry.getKey());
            }
        }
        for (String deletedId : deletedSplitIds) {
            snapshotState.getAssignedSplits().remove(deletedId);
            snapshotState.getSplitCompletedOffsets().remove(deletedId);
        }

        if ((!snapshotState.getRemainingTables().isEmpty()
                        || !snapshotState.getRemainingSplits().isEmpty())
                && snapshotState.isAssignerCompleted()) {
            return new HybridPendingSplitsState(
                    new SnapshotPhaseState(
                            snapshotState.getAlreadyProcessedTables(),
                            snapshotState.getRemainingSplits(),
                            snapshotState.getAssignedSplits(),
                            snapshotState.getSplitCompletedOffsets(),
                            false,
                            snapshotState.getRemainingTables(),
                            snapshotState.isTableIdCaseSensitive(),
                            snapshotState.isRemainingTablesCheckpointed()),
                    checkpointState.getIncrementalPhaseState());
        }
        return checkpointState;
    }

    private static void loadMysqlDriver() {
        try {
            Class.forName(MYSQL_DRIVER_CLASS);
        } catch (Exception e) {
            log.warn("Failed to load JDBC driver {}", MYSQL_DRIVER_CLASS, e);
        }
    }

    public Map<String, InstanceContext<T>> getInstances() {
        return Collections.unmodifiableMap(instances);
    }

    /** Serializable per-instance metadata and runtime factories. */
    @Getter
    public static final class InstanceContext<T> implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String instanceId;
        private final ReadonlyConfig config;
        private final List<CatalogTable> catalogTables;
        private final StartupConfig startupConfig;
        private final StopConfig stopConfig;
        private final int incrementalParallelism;
        private final SourceConfig.Factory<JdbcSourceConfig> configFactory;
        private final DataSourceDialect<JdbcSourceConfig> dialect;
        private final OffsetFactory offsetFactory;
        private final DebeziumDeserializationSchema<T> deserializationSchema;

        public InstanceContext(
                String instanceId,
                ReadonlyConfig config,
                List<CatalogTable> catalogTables,
                StartupConfig startupConfig,
                StopConfig stopConfig,
                int incrementalParallelism,
                SourceConfig.Factory<JdbcSourceConfig> configFactory,
                DataSourceDialect<JdbcSourceConfig> dialect,
                OffsetFactory offsetFactory,
                DebeziumDeserializationSchema<T> deserializationSchema) {
            this.instanceId = instanceId;
            this.config = config;
            this.catalogTables = new ArrayList<>(catalogTables);
            this.startupConfig = startupConfig;
            this.stopConfig = stopConfig;
            this.incrementalParallelism = incrementalParallelism;
            this.configFactory = configFactory;
            this.dialect = dialect;
            this.offsetFactory = offsetFactory;
            this.deserializationSchema = deserializationSchema;
        }
    }
}
