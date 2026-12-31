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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.engine.common.exception.ClassLoaderErrorCode;
import org.apache.seatunnel.engine.common.exception.ClassLoaderException;
import org.apache.seatunnel.engine.common.loader.SeaTunnelChildFirstClassLoader;

import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

@Slf4j
public class DefaultClassLoaderService implements ClassLoaderService {
    private static final long CACHE_MODE_JOB_ID = 1L;
    private final boolean cacheMode;
    private final boolean hotReloadEnabled;
    private final Map<ScopedJarKey, ClassLoaderEntry> activeCache;
    private final Map<ScopedJarKey, JobLease> jobLeases;
    private final Set<ClassLoaderEntry> retiredEntries;
    private final NodeEngine nodeEngine;
    public static final String SKIP_CHECK_JAR = "CLASSLOADER_SERVICE_SKIP_CHECK_JAR";

    /**
     * Creates the classloader service of one node.
     *
     * @param cacheMode whether loaders with equal jar identities are shared across jobs
     * @param nodeEngine owning node for local artifact checks, or null when no node is available
     */
    public DefaultClassLoaderService(boolean cacheMode, NodeEngine nodeEngine) {
        this(cacheMode, false, nodeEngine);
    }

    /**
     * Creates the classloader service of one node.
     *
     * @param cacheMode whether loaders with equal jar identities are shared across jobs
     * @param hotReloadEnabled whether cached loaders detect on-disk jar updates for new jobs
     * @param nodeEngine owning node for local artifact checks, or null when no node is available
     */
    public DefaultClassLoaderService(
            boolean cacheMode, boolean hotReloadEnabled, NodeEngine nodeEngine) {
        this.cacheMode = cacheMode;
        this.hotReloadEnabled = cacheMode && hotReloadEnabled;
        this.nodeEngine = nodeEngine;
        this.activeCache = new HashMap<>();
        this.jobLeases = new HashMap<>();
        this.retiredEntries = new HashSet<>();
        if (!cacheMode && hotReloadEnabled) {
            log.warn(
                    "classloader-cache-hot-reload is ignored when classloader-cache-mode is false");
        }
        if (this.hotReloadEnabled) {
            // Disable JVM-wide JarURLConnection caching so hot-reloaded generations of the same
            // jar path do not read stale JarFile entries or fail when a retired loader is closed.
            URLConnection.setDefaultUseCaches("jar", false);
        }
        log.info(
                "start classloader service"
                        + (cacheMode ? " with cache mode" : "")
                        + (this.hotReloadEnabled ? " and hot reload" : ""));
    }

    @SneakyThrows
    @Override
    public synchronized ClassLoader getClassLoader(long jobId, Collection<URL> jars) {
        log.debug("Get classloader for job {} with jars {}", jobId, jars);
        String urlKey = convertJarsToKey(jars);
        ScopedJarKey leaseKey = new ScopedJarKey(leaseScopeJobId(jobId), urlKey);
        JobLease existingLease = jobLeases.get(leaseKey);
        if (existingLease != null) {
            existingLease.count++;
            existingLease.entry.referenceCount++;
            return existingLease.entry.classLoader;
        }

        ScopedJarKey cacheKey = new ScopedJarKey(cacheScopeJobId(jobId), urlKey);
        String fingerprint = hotReloadEnabled ? computeFingerprint(jars) : "";
        ClassLoaderEntry entry = activeCache.get(cacheKey);
        if (entry == null || (hotReloadEnabled && !entry.fingerprint.equals(fingerprint))) {
            validateJarsExist(jars);
            ClassLoader classLoader = new SeaTunnelChildFirstClassLoader(jars);
            log.info("Create classloader for job {} with jars {}", cacheKey.jobId, jars);
            if (entry != null) {
                retireEntry(entry, jars);
            }
            entry = new ClassLoaderEntry(classLoader, fingerprint);
            activeCache.put(cacheKey, entry);
        }

        entry.referenceCount++;
        jobLeases.put(leaseKey, new JobLease(entry));
        return entry.classLoader;
    }

    @Override
    public synchronized void releaseClassLoader(long jobId, Collection<URL> jars) {
        log.debug("Release classloader for job {} with jars {}", jobId, jars);
        String urlKey = convertJarsToKey(jars);
        ScopedJarKey leaseKey = new ScopedJarKey(leaseScopeJobId(jobId), urlKey);
        JobLease lease = jobLeases.get(leaseKey);
        if (lease == null) {
            return;
        }
        lease.count--;
        if (lease.count == 0) {
            jobLeases.remove(leaseKey);
        }

        ClassLoaderEntry entry = lease.entry;
        int referenceCount = --entry.referenceCount;
        log.debug(
                "Reference count for job {} with jars {} is {}",
                cacheScopeJobId(jobId),
                jars,
                referenceCount);
        if (cacheMode) {
            if (entry.retired && referenceCount == 0) {
                retiredEntries.remove(entry);
                evictRetiredEntry(entry, jars);
            }
            return;
        }
        if (referenceCount == 0) {
            ScopedJarKey cacheKey = new ScopedJarKey(jobId, urlKey);
            activeCache.remove(cacheKey, entry);
            log.info("Release classloader for job {} with jars {}", jobId, jars);
            recycleClassLoaderFromThread(entry.classLoader);
        }
    }

    private long cacheScopeJobId(long jobId) {
        return cacheMode ? CACHE_MODE_JOB_ID : jobId;
    }

    private long leaseScopeJobId(long jobId) {
        return hotReloadEnabled ? jobId : cacheScopeJobId(jobId);
    }

    private void validateJarsExist(Collection<URL> jars) throws URISyntaxException {
        if (Objects.nonNull(nodeEngine)
                && !Boolean.parseBoolean(System.getenv().getOrDefault(SKIP_CHECK_JAR, "false"))) {
            for (URL jar : jars) {
                File file = new File(jar.toURI().getPath());
                if (!file.exists()) {
                    String host =
                            ((NodeEngineImpl) nodeEngine).getNode().getThisAddress().getHost();
                    throw new ClassLoaderException(
                            ClassLoaderErrorCode.NOT_FOUND_JAR,
                            "The jar file "
                                    + jar
                                    + " can not be found in node "
                                    + host
                                    + ", please ensure that the deployment paths of SeaTunnel on different nodes are consistent.");
                }
            }
        } else {
            log.debug("Run the test class without file checking");
        }
    }

    private void retireEntry(ClassLoaderEntry entry, Collection<URL> jars) {
        entry.retired = true;
        log.info(
                "Detected jar update for jars {}; retiring previous classloader (activeRefs={})",
                jars,
                entry.referenceCount);
        if (entry.referenceCount == 0) {
            evictRetiredEntry(entry, jars);
        } else {
            retiredEntries.add(entry);
        }
    }

    private static void evictRetiredEntry(ClassLoaderEntry entry, Collection<URL> jars) {
        log.info("Evicted and closed retired classloader for jars {}", jars);
        recycleClassLoaderFromThread(entry.classLoader);
        closeClassLoader(entry.classLoader);
    }

    private static void recycleClassLoaderFromThread(ClassLoader classLoader) {
        Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getContextClassLoader() == classLoader)
                .forEach(
                        thread -> {
                            log.info("recycle classloader for thread " + thread.getName());
                            thread.setContextClassLoader(null);
                        });
    }

    private static void closeClassLoader(ClassLoader classLoader) {
        if (classLoader instanceof Closeable) {
            try {
                ((Closeable) classLoader).close();
            } catch (IOException e) {
                log.warn("Failed to close classloader {}", classLoader, e);
            }
        }
    }

    private static String convertJarsToKey(Collection<URL> jars) {
        return jars.stream()
                .map(URL::toString)
                .distinct()
                .sorted()
                .collect(Collectors.joining("\n"));
    }

    private static String computeFingerprint(Collection<URL> jars) {
        if (jars.isEmpty()) {
            return "";
        }
        Map<String, URL> uniqueJars = new TreeMap<>();
        for (URL jar : jars) {
            uniqueJars.putIfAbsent(jar.toString(), jar);
        }
        StringBuilder fingerprint = new StringBuilder();
        for (Map.Entry<String, URL> entry : uniqueJars.entrySet()) {
            if (fingerprint.length() > 0) {
                fingerprint.append('\n');
            }
            fingerprint.append(jarFingerprint(entry.getKey(), entry.getValue()));
        }
        return fingerprint.toString();
    }

    private static String jarFingerprint(String url, URL jar) {
        if (!"file".equalsIgnoreCase(jar.getProtocol())) {
            return url;
        }
        try {
            Path path = Paths.get(jar.toURI());
            BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
            Object fileKey = attrs.fileKey();
            return url
                    + "|"
                    + attrs.lastModifiedTime().toInstant()
                    + "|"
                    + attrs.size()
                    + "|"
                    + (fileKey != null ? fileKey : "");
        } catch (IOException | URISyntaxException | IllegalArgumentException e) {
            return url + "|missing";
        }
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized Optional<ClassLoader> queryClassLoaderById(
            long jobId, Collection<URL> jars) {
        String urlKey = convertJarsToKey(jars);
        JobLease lease = jobLeases.get(new ScopedJarKey(leaseScopeJobId(jobId), urlKey));
        if (lease != null) {
            return Optional.of(lease.entry.classLoader);
        }
        ClassLoaderEntry entry = activeCache.get(new ScopedJarKey(cacheScopeJobId(jobId), urlKey));
        return entry == null ? Optional.empty() : Optional.of(entry.classLoader);
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized int queryClassLoaderReferenceCount(long jobId, Collection<URL> jars) {
        String urlKey = convertJarsToKey(jars);
        JobLease lease = jobLeases.get(new ScopedJarKey(leaseScopeJobId(jobId), urlKey));
        if (lease != null) {
            return lease.entry.referenceCount;
        }
        ClassLoaderEntry entry = activeCache.get(new ScopedJarKey(cacheScopeJobId(jobId), urlKey));
        return entry == null ? 0 : entry.referenceCount;
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized int queryClassLoaderCount() {
        return activeCache.size() + retiredEntries.size();
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized int queryRetiredClassLoaderCount() {
        return retiredEntries.size();
    }

    @Override
    public synchronized void close() {
        log.info("close classloader service");
        activeCache.values().forEach(entry -> closeClassLoader(entry.classLoader));
        retiredEntries.forEach(entry -> closeClassLoader(entry.classLoader));
        activeCache.clear();
        retiredEntries.clear();
        jobLeases.clear();
    }

    private static final class ScopedJarKey {
        private final long jobId;
        private final String urlKey;

        private ScopedJarKey(long jobId, String urlKey) {
            this.jobId = jobId;
            this.urlKey = urlKey;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ScopedJarKey)) {
                return false;
            }
            ScopedJarKey that = (ScopedJarKey) o;
            return jobId == that.jobId && Objects.equals(urlKey, that.urlKey);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, urlKey);
        }
    }

    private static final class ClassLoaderEntry {
        private final ClassLoader classLoader;
        private final String fingerprint;
        private int referenceCount;
        private boolean retired;

        private ClassLoaderEntry(ClassLoader classLoader, String fingerprint) {
            this.classLoader = classLoader;
            this.fingerprint = fingerprint;
        }
    }

    private static final class JobLease {
        private final ClassLoaderEntry entry;
        private int count = 1;

        private JobLease(ClassLoaderEntry entry) {
            this.entry = entry;
        }
    }
}
