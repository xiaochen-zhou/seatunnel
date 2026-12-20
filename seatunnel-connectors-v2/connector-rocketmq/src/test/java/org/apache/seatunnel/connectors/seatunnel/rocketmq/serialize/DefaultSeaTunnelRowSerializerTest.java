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

package org.apache.seatunnel.connectors.seatunnel.rocketmq.serialize;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.SchemaFormat;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.sink.RocketMqSinkFactory;
import org.apache.seatunnel.format.json.exception.SeaTunnelJsonFormatException;

import org.apache.rocketmq.common.message.Message;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class DefaultSeaTunnelRowSerializerTest {

    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "name"},
                    new SeaTunnelDataType<?>[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});

    private static SeaTunnelRow row(RowKind kind, int id, String name) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {id, name});
        row.setRowKind(kind);
        return row;
    }

    @Test
    void testSchemaFormatFind() {
        Assertions.assertEquals(SchemaFormat.CANAL_JSON, SchemaFormat.find("canal_json"));
        Assertions.assertEquals(SchemaFormat.DEBEZIUM_JSON, SchemaFormat.find("DEBEZIUM_JSON"));
        Assertions.assertEquals(SchemaFormat.OGG_JSON, SchemaFormat.find("ogg_json"));
        Assertions.assertEquals(SchemaFormat.MAXWELL_JSON, SchemaFormat.find("maxwell_json"));
        Assertions.assertThrows(
                SeaTunnelJsonFormatException.class, () -> SchemaFormat.find("unknown"));
    }

    @Test
    void testCanalJsonSplitAndMergeUpdate() {
        DefaultSeaTunnelRowSerializer splitSerializer =
                new DefaultSeaTunnelRowSerializer(
                        "t",
                        "tag1",
                        Collections.singletonList("id"),
                        ROW_TYPE,
                        SchemaFormat.CANAL_JSON,
                        ",");
        Message beforeMsg = splitSerializer.serializeRow(row(RowKind.UPDATE_BEFORE, 1, "old"));
        Message afterMsg = splitSerializer.serializeRow(row(RowKind.UPDATE_AFTER, 1, "new"));
        Assertions.assertNotNull(beforeMsg);
        Assertions.assertNotNull(afterMsg);
        Assertions.assertEquals("{\"id\":1}", beforeMsg.getKeys());
        String beforeJson = new String(beforeMsg.getBody(), StandardCharsets.UTF_8);
        String afterJson = new String(afterMsg.getBody(), StandardCharsets.UTF_8);
        Assertions.assertTrue(beforeJson.contains("\"type\":\"DELETE\""));
        Assertions.assertTrue(beforeJson.contains("\"name\":\"old\""));
        Assertions.assertTrue(afterJson.contains("\"type\":\"INSERT\""));
        Assertions.assertTrue(afterJson.contains("\"name\":\"new\""));

        DefaultSeaTunnelRowSerializer mergeSerializer =
                new DefaultSeaTunnelRowSerializer(
                        "t",
                        "tag1",
                        Collections.singletonList("id"),
                        ROW_TYPE,
                        SchemaFormat.CANAL_JSON,
                        ",",
                        true);
        Assertions.assertNull(mergeSerializer.serializeRow(row(RowKind.UPDATE_BEFORE, 1, "old")));
        Message mergedMsg = mergeSerializer.serializeRow(row(RowKind.UPDATE_AFTER, 1, "new"));
        Assertions.assertNotNull(mergedMsg);
        Assertions.assertEquals("{\"id\":1}", mergedMsg.getKeys());
        String mergedJson = new String(mergedMsg.getBody(), StandardCharsets.UTF_8);
        Assertions.assertTrue(mergedJson.contains("\"type\":\"UPDATE\""));
        Assertions.assertTrue(mergedJson.contains("\"old\":[{\"id\":1,\"name\":\"old\"}]"));
        Assertions.assertTrue(mergedJson.contains("\"data\":[{\"id\":1,\"name\":\"new\"}]"));
    }

    @Test
    void testDebeziumOggMaxwellMergeUpdate() {
        DefaultSeaTunnelRowSerializer debezium =
                new DefaultSeaTunnelRowSerializer(
                        "t", null, ROW_TYPE, SchemaFormat.DEBEZIUM_JSON, ",", true);
        Assertions.assertNull(debezium.serializeRow(row(RowKind.UPDATE_BEFORE, 2, "a")));
        Message dbzMsg = debezium.serializeRow(row(RowKind.UPDATE_AFTER, 2, "b"));
        Assertions.assertNotNull(dbzMsg);
        String dbzJson = new String(dbzMsg.getBody(), StandardCharsets.UTF_8);
        Assertions.assertTrue(dbzJson.contains("\"op\":\"u\""));
        Assertions.assertTrue(dbzJson.contains("\"before\":{\"id\":2,\"name\":\"a\"}"));
        Assertions.assertTrue(dbzJson.contains("\"after\":{\"id\":2,\"name\":\"b\"}"));

        DefaultSeaTunnelRowSerializer ogg =
                new DefaultSeaTunnelRowSerializer(
                        "t", null, ROW_TYPE, SchemaFormat.OGG_JSON, ",", true);
        Assertions.assertNull(ogg.serializeRow(row(RowKind.UPDATE_BEFORE, 3, "x")));
        Message oggMsg = ogg.serializeRow(row(RowKind.UPDATE_AFTER, 3, "y"));
        Assertions.assertNotNull(oggMsg);
        String oggJson = new String(oggMsg.getBody(), StandardCharsets.UTF_8);
        Assertions.assertTrue(oggJson.contains("\"op_type\":\"U\""));
        Assertions.assertTrue(oggJson.contains("\"before\":{\"id\":3,\"name\":\"x\"}"));
        Assertions.assertTrue(oggJson.contains("\"after\":{\"id\":3,\"name\":\"y\"}"));

        DefaultSeaTunnelRowSerializer maxwell =
                new DefaultSeaTunnelRowSerializer(
                        "t", null, ROW_TYPE, SchemaFormat.MAXWELL_JSON, ",", true);
        Assertions.assertNull(maxwell.serializeRow(row(RowKind.UPDATE_BEFORE, 4, "m")));
        Message mwMsg = maxwell.serializeRow(row(RowKind.UPDATE_AFTER, 4, "n"));
        Assertions.assertNotNull(mwMsg);
        String mwJson = new String(mwMsg.getBody(), StandardCharsets.UTF_8);
        Assertions.assertTrue(mwJson.contains("\"type\":\"update\""));
        Assertions.assertTrue(mwJson.contains("\"old\":{\"id\":4,\"name\":\"m\"}"));
        Assertions.assertTrue(mwJson.contains("\"data\":{\"id\":4,\"name\":\"n\"}"));
    }

    @Test
    void testSinkFactoryAcceptsCdcFormatsAndMergeUpdateEvent() {
        Map<String, Object> config = new HashMap<>();
        config.put("name.srv.addr", "localhost:9876");
        config.put("topic", "cdc_orders");
        config.put("format", "debezium_json");
        config.put("merge_update_event", true);

        Assertions.assertDoesNotThrow(
                () ->
                        ConfigValidator.of(ReadonlyConfig.fromMap(config))
                                .validate(new RocketMqSinkFactory().optionRule()));
    }
}
