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

package org.apache.seatunnel.engine.core.classloader;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.engine.common.exception.ClassLoaderException;
import org.apache.seatunnel.engine.common.loader.SeaTunnelChildFirstClassLoader;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

public class ClassLoaderServiceCacheModeTest extends AbstractClassLoaderServiceTest {

    @TempDir private Path jarDirectory;

    @Override
    boolean cacheMode() {
        return true;
    }

    @Test
    void testSameJarInSameJob() throws MalformedURLException {
        classLoaderService.getClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///fake.jar"), new URL("file:///console.jar")));
        classLoaderService.getClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
        classLoaderService.releaseClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
        classLoaderService.releaseClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
    }

    @Test
    void testSameJarInDifferentJob() throws MalformedURLException {
        classLoaderService.getClassLoader(
                2L,
                Lists.newArrayList(new URL("file:///fake.jar"), new URL("file:///console.jar")));
        classLoaderService.getClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
        classLoaderService.releaseClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
        classLoaderService.releaseClassLoader(
                2L,
                Lists.newArrayList(new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
    }

    @Test
    void testHotReloadDisabledByDefaultKeepsCachedClassLoader() throws Exception {
        Path jar = jarDirectory.resolve("connector-default-off.jar");
        writeJarWithResource(jar, "version.txt", "v1");
        List<URL> jars = Collections.singletonList(jar.toUri().toURL());

        ClassLoader loaderV1 = classLoaderService.getClassLoader(10L, jars);
        classLoaderService.releaseClassLoader(10L, jars);

        atomicReplaceJar(jar, "version.txt", "v2");

        ClassLoader loaderV2 = classLoaderService.getClassLoader(11L, jars);
        Assertions.assertSame(loaderV1, loaderV2);
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderCount());
        Assertions.assertEquals(0, classLoaderService.queryRetiredClassLoaderCount());
        classLoaderService.releaseClassLoader(11L, jars);
    }

    @Test
    void testHotReloadAfterAtomicJarReplaceWithIdleCache() throws Exception {
        DefaultClassLoaderService hotReloadService =
                new DefaultClassLoaderService(true, true, null);
        try {
            Path jar = jarDirectory.resolve("connector-demo.jar");
            writeJarWithResource(jar, "version.txt", "v1");
            List<URL> jars = Collections.singletonList(jar.toUri().toURL());

            ClassLoader loaderV1 = hotReloadService.getClassLoader(10L, jars);
            Assertions.assertEquals("v1", readResourceViaOpenStream(loaderV1, "version.txt"));
            Assertions.assertEquals("v1", readResourceViaStream(loaderV1, "version.txt"));
            hotReloadService.releaseClassLoader(10L, jars);
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(0, hotReloadService.queryRetiredClassLoaderCount());

            // Atomic replace with same filename (and even same byte length "v1" -> "v2")
            atomicReplaceJar(jar, "version.txt", "v2");

            // Same jobId resuming (e.g. savepoint restore) or a new jobId must load v2
            ClassLoader loaderV2 = hotReloadService.getClassLoader(10L, jars);
            Assertions.assertNotSame(loaderV1, loaderV2);
            Assertions.assertEquals("v2", readResourceViaStream(loaderV2, "version.txt"));
            Assertions.assertEquals("v2", readResourceViaOpenStream(loaderV2, "version.txt"));
            // Previous idle generation was immediately evicted and closed
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(0, hotReloadService.queryRetiredClassLoaderCount());
            Assertions.assertNull(
                    ((SeaTunnelChildFirstClassLoader) loaderV1).findResource("version.txt"));

            // Subsequent job reuses cached v2 classloader
            ClassLoader loaderV2Reuse = hotReloadService.getClassLoader(11L, jars);
            Assertions.assertSame(loaderV2, loaderV2Reuse);
            Assertions.assertEquals(2, hotReloadService.queryClassLoaderReferenceCount(11L, jars));
        } finally {
            hotReloadService.close();
        }
    }

    @Test
    void testHotReloadKeepsRunningJobPinnedAndClosesRetiredLoaderOnRelease() throws Exception {
        DefaultClassLoaderService hotReloadService =
                new DefaultClassLoaderService(true, true, null);
        try {
            Path jar = jarDirectory.resolve("connector-stream.jar");
            writeJarWithResource(jar, "version.txt", "v1");
            List<URL> jars = Collections.singletonList(jar.toUri().toURL());

            // Job 100 starts on v1 and remains running
            ClassLoader job100First = hotReloadService.getClassLoader(100L, jars);
            Assertions.assertEquals("v1", readResourceViaStream(job100First, "version.txt"));

            // Operator atomically replaces jar on disk while Job 100 is still active
            atomicReplaceJar(jar, "version.txt", "v2");

            // Job 200 starts and picks up v2; v1 is retired while still pinned by Job 100
            ClassLoader job200 = hotReloadService.getClassLoader(200L, jars);
            Assertions.assertNotSame(job100First, job200);
            Assertions.assertEquals("v2", readResourceViaStream(job200, "version.txt"));
            Assertions.assertEquals(2, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(1, hotReloadService.queryRetiredClassLoaderCount());

            // Second acquisition by the already-running Job 100 stays pinned to v1
            ClassLoader job100Second = hotReloadService.getClassLoader(100L, jars);
            Assertions.assertSame(job100First, job100Second);
            Assertions.assertEquals(2, hotReloadService.queryClassLoaderReferenceCount(100L, jars));
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderReferenceCount(200L, jars));

            // First release by Job 100 keeps v1 alive (refCount 2 -> 1)
            hotReloadService.releaseClassLoader(100L, jars);
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderReferenceCount(100L, jars));
            Assertions.assertEquals(1, hotReloadService.queryRetiredClassLoaderCount());
            Assertions.assertEquals(2, hotReloadService.queryClassLoaderCount());

            // Final release by Job 100 evicts & closes v1 without affecting Job 200's v2 refCount
            hotReloadService.releaseClassLoader(100L, jars);
            Assertions.assertEquals(0, hotReloadService.queryRetiredClassLoaderCount());
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderReferenceCount(200L, jars));
            Assertions.assertSame(job200, hotReloadService.queryClassLoaderById(200L, jars).get());
            // Closing retired v1 must not break v2's resource access
            Assertions.assertEquals("v2", readResourceViaStream(job200, "version.txt"));
            Assertions.assertEquals("v2", readResourceViaOpenStream(job200, "version.txt"));

            // Release Job 200 leaves active v2 cached at refCount 0
            hotReloadService.releaseClassLoader(200L, jars);
            Assertions.assertEquals(0, hotReloadService.queryClassLoaderReferenceCount(200L, jars));
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderCount());
        } finally {
            hotReloadService.close();
        }
    }

    @Test
    void testHotReloadLoadsUpdatedBytecodeWhileRunningJobKeepsOldClass() throws Exception {
        DefaultClassLoaderService hotReloadService =
                new DefaultClassLoaderService(true, true, null);
        try {
            Path jar = jarDirectory.resolve("connector-bytecode.jar");
            writeJarWithCompiledClass(jar, "com.example.hotreload.PluginVersion", "v1");
            List<URL> jars = Collections.singletonList(jar.toUri().toURL());

            ClassLoader loaderV1 = hotReloadService.getClassLoader(401L, jars);
            Class<?> classV1 = loaderV1.loadClass("com.example.hotreload.PluginVersion");
            Assertions.assertEquals("v1", classV1.getMethod("version").invoke(null));
            Assertions.assertEquals(
                    "com.example.hotreload.PluginVersion:v1",
                    readServiceDescriptor(loaderV1, "META-INF/services/com.example.hotreload.Spi"));

            // Atomically swap jar on disk with updated bytecode while job 401 is still active
            Path staging = jarDirectory.resolve("connector-bytecode-v2.jar");
            writeJarWithCompiledClass(staging, "com.example.hotreload.PluginVersion", "v2-updated");
            Files.setLastModifiedTime(staging, FileTime.from(Instant.now().plusSeconds(2)));
            Files.move(staging, jar, StandardCopyOption.REPLACE_EXISTING);

            ClassLoader loaderV2 = hotReloadService.getClassLoader(402L, jars);
            Assertions.assertNotSame(loaderV1, loaderV2);
            Class<?> classV2 = loaderV2.loadClass("com.example.hotreload.PluginVersion");
            Assertions.assertNotSame(classV1, classV2);
            Assertions.assertEquals("v2-updated", classV2.getMethod("version").invoke(null));
            // ServiceLoader-style getResources + openStream must see v2 metadata while v1 is open
            Assertions.assertEquals(
                    "com.example.hotreload.PluginVersion:v2-updated",
                    readServiceDescriptor(loaderV2, "META-INF/services/com.example.hotreload.Spi"));
            // Running job 401 still invokes v1 bytecode untouched
            Assertions.assertEquals("v1", classV1.getMethod("version").invoke(null));

            hotReloadService.releaseClassLoader(401L, jars);
            Assertions.assertEquals(0, hotReloadService.queryRetiredClassLoaderCount());
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals("v2-updated", classV2.getMethod("version").invoke(null));
            Assertions.assertEquals(
                    "com.example.hotreload.PluginVersion:v2-updated",
                    readServiceDescriptor(loaderV2, "META-INF/services/com.example.hotreload.Spi"));

            hotReloadService.releaseClassLoader(402L, jars);
        } finally {
            hotReloadService.close();
        }
    }

    @Test
    void testMultipleConcurrentGenerationsEvictedIndependently() throws Exception {
        DefaultClassLoaderService hotReloadService =
                new DefaultClassLoaderService(true, true, null);
        try {
            Path jar = jarDirectory.resolve("connector-multi-gen.jar");
            writeJarWithResource(jar, "version.txt", "v1");
            List<URL> jars = Collections.singletonList(jar.toUri().toURL());

            ClassLoader clV1 = hotReloadService.getClassLoader(101L, jars);
            atomicReplaceJar(jar, "version.txt", "v2");
            ClassLoader clV2 = hotReloadService.getClassLoader(102L, jars);
            atomicReplaceJar(jar, "version.txt", "v3");
            ClassLoader clV3 = hotReloadService.getClassLoader(103L, jars);

            Assertions.assertNotSame(clV1, clV2);
            Assertions.assertNotSame(clV2, clV3);
            Assertions.assertEquals(3, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(2, hotReloadService.queryRetiredClassLoaderCount());

            // Release out of order: v1, then v3 (active), then v2
            hotReloadService.releaseClassLoader(101L, jars);
            Assertions.assertEquals(2, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(1, hotReloadService.queryRetiredClassLoaderCount());

            hotReloadService.releaseClassLoader(103L, jars);
            Assertions.assertEquals(2, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(1, hotReloadService.queryRetiredClassLoaderCount());

            hotReloadService.releaseClassLoader(102L, jars);
            Assertions.assertEquals(1, hotReloadService.queryClassLoaderCount());
            Assertions.assertEquals(0, hotReloadService.queryRetiredClassLoaderCount());
            Assertions.assertSame(clV3, hotReloadService.queryClassLoaderById(103L, jars).get());
        } finally {
            hotReloadService.close();
        }
    }

    @Test
    void testDeletedJarFailsValidationWithoutRetiringActiveEntry() throws Exception {
        Node mockNode = Mockito.mock(Node.class);
        Mockito.when(mockNode.getThisAddress()).thenReturn(new Address("localhost", 5801));
        NodeEngineImpl mockNodeEngine = Mockito.mock(NodeEngineImpl.class);
        Mockito.when(mockNodeEngine.getNode()).thenReturn(mockNode);

        DefaultClassLoaderService service =
                new DefaultClassLoaderService(true, true, mockNodeEngine);
        try {
            Path jar = jarDirectory.resolve("connector-vanish.jar");
            writeJarWithResource(jar, "version.txt", "v1");
            List<URL> jars = Collections.singletonList(jar.toUri().toURL());

            ClassLoader clV1 = service.getClassLoader(301L, jars);
            Files.delete(jar);

            // New job sees missing jar and fails cleanly; Job 301 keeps its active classloader
            Assertions.assertThrows(
                    ClassLoaderException.class, () -> service.getClassLoader(302L, jars));
            Assertions.assertEquals(1, service.queryClassLoaderCount());
            Assertions.assertEquals(0, service.queryRetiredClassLoaderCount());
            Assertions.assertSame(clV1, service.getClassLoader(301L, jars));
        } finally {
            service.close();
        }
    }

    @Test
    void testHotReloadIgnoredWhenCacheModeDisabled() throws Exception {
        DefaultClassLoaderService service = new DefaultClassLoaderService(false, true, null);
        try {
            Path jar = jarDirectory.resolve("connector-nocache.jar");
            writeJarWithResource(jar, "version.txt", "v1");
            List<URL> jars = Collections.singletonList(jar.toUri().toURL());

            ClassLoader cl1 = service.getClassLoader(501L, jars);
            ClassLoader cl2 = service.getClassLoader(502L, jars);
            Assertions.assertNotSame(cl1, cl2);
            Assertions.assertEquals(2, service.queryClassLoaderCount());
            Assertions.assertEquals(0, service.queryRetiredClassLoaderCount());

            service.releaseClassLoader(501L, jars);
            service.releaseClassLoader(502L, jars);
            Assertions.assertEquals(0, service.queryClassLoaderCount());
        } finally {
            service.close();
        }
    }

    private void atomicReplaceJar(Path targetJar, String entryName, String content)
            throws IOException {
        Path staging = jarDirectory.resolve(targetJar.getFileName() + ".tmp." + System.nanoTime());
        writeJarWithResource(staging, entryName, content);
        // Ensure mtime also advances on filesystems without POSIX inode fileKey (e.g. Windows)
        FileTime previous = Files.getLastModifiedTime(targetJar);
        Files.setLastModifiedTime(staging, FileTime.from(previous.toInstant().plusSeconds(1)));
        Files.move(staging, targetJar, StandardCopyOption.REPLACE_EXISTING);
    }

    private static void writeJarWithResource(Path jar, String entryName, String content)
            throws IOException {
        Files.createDirectories(jar.getParent());
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.putNextEntry(new JarEntry(entryName));
            out.write(content.getBytes(StandardCharsets.UTF_8));
            out.closeEntry();
        }
    }

    private void writeJarWithCompiledClass(Path jar, String fqcn, String versionValue)
            throws IOException {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        Assertions.assertNotNull(compiler, "JDK compiler is required for bytecode hot-reload test");
        int lastDot = fqcn.lastIndexOf('.');
        String pkg = fqcn.substring(0, lastDot);
        String simpleName = fqcn.substring(lastDot + 1);
        Path compileDir = Files.createTempDirectory(jarDirectory, "compile-");
        Path sourceDir = compileDir.resolve(pkg.replace('.', '/'));
        Files.createDirectories(sourceDir);
        Path sourceFile = sourceDir.resolve(simpleName + ".java");
        String source =
                "package "
                        + pkg
                        + ";\n"
                        + "public class "
                        + simpleName
                        + " {\n"
                        + "    public static String version() { return \""
                        + versionValue
                        + "\"; }\n"
                        + "}\n";
        Files.writeString(sourceFile, source, StandardCharsets.UTF_8);
        int exitCode =
                compiler.run(
                        null,
                        null,
                        null,
                        "-d",
                        compileDir.toString(),
                        sourceFile.toAbsolutePath().toString());
        Assertions.assertEquals(0, exitCode, "Compilation failed for " + fqcn);

        String classEntry = fqcn.replace('.', '/') + ".class";
        byte[] bytecode = Files.readAllBytes(compileDir.resolve(classEntry));
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.putNextEntry(new JarEntry(classEntry));
            out.write(bytecode);
            out.closeEntry();
            out.putNextEntry(new JarEntry("META-INF/services/com.example.hotreload.Spi"));
            out.write((fqcn + ":" + versionValue).getBytes(StandardCharsets.UTF_8));
            out.closeEntry();
        }
    }

    private static String readServiceDescriptor(ClassLoader loader, String name)
            throws IOException {
        Enumeration<URL> resources = loader.getResources(name);
        Assertions.assertTrue(resources.hasMoreElements(), "Service descriptor missing: " + name);
        URL first = resources.nextElement();
        try (InputStream in = first.openStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String readResourceViaStream(ClassLoader loader, String name)
            throws IOException {
        try (InputStream in = loader.getResourceAsStream(name)) {
            Assertions.assertNotNull(in, "Resource not found: " + name);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String readResourceViaOpenStream(ClassLoader loader, String name)
            throws IOException {
        URL url = loader.getResource(name);
        Assertions.assertNotNull(url, "Resource URL not found: " + name);
        try (InputStream in = url.openStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
