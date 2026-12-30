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
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseAlreadyExistException;

import org.apache.paimon.catalog.Catalog;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class PaimonCatalogCreateDatabaseTest {

    private static final String CATALOG_NAME = "paimon_catalog";
    private static final TablePath TABLE_PATH = TablePath.of("orders_db", "orders");
    private static final String HIVE_ALREADY_EXISTS_CLASS =
            "org.apache.hadoop.hive.metastore.api.AlreadyExistsException";

    @TempDir static Path tempDir;

    private static URLClassLoader stubClassLoader;
    private static Constructor<? extends Exception> hiveAlreadyExistsConstructor;

    @BeforeAll
    static void initHiveAlreadyExistsException() throws Exception {
        Class<?> exceptionClass;
        try {
            exceptionClass = Class.forName(HIVE_ALREADY_EXISTS_CLASS);
        } catch (ClassNotFoundException ignored) {
            Path sourceFile =
                    tempDir.resolve(
                            "org/apache/hadoop/hive/metastore/api/AlreadyExistsException.java");
            Files.createDirectories(sourceFile.getParent());
            String source =
                    "package org.apache.hadoop.hive.metastore.api;\n"
                            + "public class AlreadyExistsException extends Exception {\n"
                            + "    public AlreadyExistsException(String message) {\n"
                            + "        super(message);\n"
                            + "    }\n"
                            + "}\n";
            Files.write(sourceFile, source.getBytes(StandardCharsets.UTF_8));
            JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
            assertNotNull(compiler, "JDK JavaCompiler is required to compile test stub");
            int exitCode =
                    compiler.run(null, null, null, "-d", tempDir.toString(), sourceFile.toString());
            assertEquals(0, exitCode, "Failed to compile Hive AlreadyExistsException test stub");
            stubClassLoader =
                    new URLClassLoader(
                            new URL[] {tempDir.toUri().toURL()},
                            PaimonCatalogCreateDatabaseTest.class.getClassLoader());
            exceptionClass = stubClassLoader.loadClass(HIVE_ALREADY_EXISTS_CLASS);
        }
        hiveAlreadyExistsConstructor =
                exceptionClass.asSubclass(Exception.class).getConstructor(String.class);
    }

    @AfterAll
    static void closeStubClassLoader() throws Exception {
        if (stubClassLoader != null) {
            stubClassLoader.close();
            stubClassLoader = null;
        }
    }

    @Test
    void ignoresHiveAlreadyExistsExceptionWhenIgnoreIfExistsIsTrue() throws Exception {
        Catalog delegate = mock(Catalog.class);
        doThrow(
                        new RuntimeException(
                                "Failed to create database orders_db",
                                newHiveAlreadyExistsException("Database orders_db already exists")))
                .when(delegate)
                .createDatabase("orders_db", true);

        PaimonCatalog catalog = newCatalogWithDelegate(hiveBaseProps(), delegate);

        assertDoesNotThrow(() -> catalog.createDatabase(TABLE_PATH, true));
        verify(delegate).createDatabase("orders_db", true);
    }

    @Test
    void ignoresHiveAlreadyExistsExceptionWithDatabasePropsWhenIgnoreIfExistsIsTrue()
            throws Exception {
        Map<String, String> dbProps = Collections.singletonMap(Catalog.COMMENT_PROP, "orders");
        Map<String, Object> props = hiveBaseProps();
        props.put("paimon.database.props", dbProps);

        Catalog delegate = mock(Catalog.class);
        doThrow(
                        new RuntimeException(
                                "Failed to create database orders_db",
                                newHiveAlreadyExistsException("Database orders_db already exists")))
                .when(delegate)
                .createDatabase("orders_db", true, dbProps);

        PaimonCatalog catalog = newCatalogWithDelegate(props, delegate);

        assertDoesNotThrow(() -> catalog.createDatabase(TABLE_PATH, true));
        verify(delegate).createDatabase("orders_db", true, dbProps);
    }

    @Test
    void ignoresNestedHiveAlreadyExistsExceptionWhenIgnoreIfExistsIsTrue() throws Exception {
        Catalog delegate = mock(Catalog.class);
        Throwable nested =
                new RuntimeException(
                        "Failed to create database orders_db",
                        new InvocationTargetException(
                                newHiveAlreadyExistsException(
                                        "Database orders_db already exists")));
        doThrow(nested).when(delegate).createDatabase("orders_db", true);

        PaimonCatalog catalog = newCatalogWithDelegate(hiveBaseProps(), delegate);

        assertDoesNotThrow(() -> catalog.createDatabase(TABLE_PATH, true));
        verify(delegate).createDatabase("orders_db", true);
    }

    @Test
    void throwsDatabaseAlreadyExistExceptionForHiveAlreadyExistsWhenIgnoreIfExistsIsFalse()
            throws Exception {
        Catalog delegate = mock(Catalog.class);
        RuntimeException hiveWrapped =
                new RuntimeException(
                        "Failed to create database orders_db",
                        newHiveAlreadyExistsException("Database orders_db already exists"));
        doThrow(hiveWrapped).when(delegate).createDatabase("orders_db", false);

        PaimonCatalog catalog = newCatalogWithDelegate(hiveBaseProps(), delegate);

        DatabaseAlreadyExistException thrown =
                assertThrows(
                        DatabaseAlreadyExistException.class,
                        () -> catalog.createDatabase(TABLE_PATH, false));
        assertSame(hiveWrapped, thrown.getCause());
    }

    @Test
    void rethrowsOtherRuntimeExceptionsWhenIgnoreIfExistsIsTrue() throws Exception {
        Catalog delegate = mock(Catalog.class);
        RuntimeException failure =
                new RuntimeException(
                        "Failed to create database orders_db",
                        new IOException("Metastore unreachable"));
        doThrow(failure).when(delegate).createDatabase("orders_db", true);

        PaimonCatalog catalog = newCatalogWithDelegate(hiveBaseProps(), delegate);

        RuntimeException thrown =
                assertThrows(
                        RuntimeException.class, () -> catalog.createDatabase(TABLE_PATH, true));
        assertSame(failure, thrown);
    }

    @Test
    void handlesPaimonDatabaseAlreadyExistExceptionAccordingToIgnoreIfExists() throws Exception {
        Catalog delegate = mock(Catalog.class);
        Catalog.DatabaseAlreadyExistException paimonException =
                new Catalog.DatabaseAlreadyExistException("orders_db");
        doThrow(paimonException).when(delegate).createDatabase("orders_db", true);
        doThrow(paimonException).when(delegate).createDatabase("orders_db", false);

        PaimonCatalog catalog = newCatalogWithDelegate(hiveBaseProps(), delegate);

        assertDoesNotThrow(() -> catalog.createDatabase(TABLE_PATH, true));
        DatabaseAlreadyExistException thrown =
                assertThrows(
                        DatabaseAlreadyExistException.class,
                        () -> catalog.createDatabase(TABLE_PATH, false));
        assertSame(paimonException, thrown.getCause());
    }

    private static Exception newHiveAlreadyExistsException(String message) throws Exception {
        return hiveAlreadyExistsConstructor.newInstance(message);
    }

    private static PaimonCatalog newCatalogWithDelegate(Map<String, Object> props, Catalog delegate)
            throws Exception {
        PaimonCatalog catalog = new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(props));
        Field catalogField = PaimonCatalog.class.getDeclaredField("catalog");
        catalogField.setAccessible(true);
        catalogField.set(catalog, delegate);
        return catalog;
    }

    private static Map<String, Object> hiveBaseProps() {
        Map<String, Object> props = new HashMap<>();
        props.put("warehouse", "hdfs://nameservice1/warehouse");
        props.put("database", "orders_db");
        props.put("table", "orders");
        props.put("catalog_type", "hive");
        props.put("catalog_uri", "thrift://127.0.0.1:9083");
        return props;
    }
}
