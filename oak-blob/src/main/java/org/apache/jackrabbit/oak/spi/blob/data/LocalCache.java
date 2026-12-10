/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// copied from Apache Jackrabbit jackrabbit-data module; original class org.apache.jackrabbit.core.data.LocalCache

package org.apache.jackrabbit.oak.spi.blob.data;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.jackrabbit.util.TransientFileFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class implements a LRU cache used by {@link CachingDataStore}. If cache
 * size exceeds limit, this cache goes in purge mode. In purge mode any
 * operation to cache is no-op. After purge cache size would be less than
 * cachePurgeResizeFactor * maximum size.
 */
public class LocalCache {

    /**
     * Logger instance.
     */
    static final Logger LOG = LoggerFactory.getLogger(LocalCache.class);

    /**
     * The file names of the files that need to be deleted.
     */
    final Set<String> toBeDeleted = new HashSet<String>();

    /**
     * The filename Vs file size LRU cache.
     */
    LRUCache cache;

    /**
     * The directory where the files are created.
     */
    private final File directory;

    /**
     * The directory where tmp files are created.
     */
    private final File tmp;

    private final CompletableFuture<Void> initialization;

    private final ReentrantReadWriteLock fileAdmission = new ReentrantReadWriteLock();
    private final Map<String, Integer> registeringUploads = new ConcurrentHashMap<>();

    /**
     * If true cache is in purgeMode and not available. All operation would be
     * no-op.
     */
    private volatile boolean purgeMode;

    private volatile boolean closed;
    
    private AsyncUploadCache asyncUploadCache;
    
    private AtomicLong cacheMissCounter = new AtomicLong();
    
    private AtomicLong cacheMissDuration = new AtomicLong();
    

    /**
     * Build the LRU cache asynchronously from files located at 'path'.
     * If the cache size exceeds its limit, it enters purge mode.
     * 
     * @param path file system path
     * @param tmpPath temporary directory used by cache.
     * @param maxSizeInBytes maximum size of cache.
     * @param cachePurgeTrigFactor factor which triggers cache to purge mode.
     * That is if current size exceed (cachePurgeTrigFactor * maxSizeInBytes), the
     * cache will go in auto-purge mode.
     * @param cachePurgeResizeFactor after cache purge size of cache will be
     * just less (cachePurgeResizeFactor * maxSizeInBytes).
     * @param asyncUploadCache {@link AsyncUploadCache}
     */
    public LocalCache(String path, String tmpPath, long maxSizeInBytes, double cachePurgeTrigFactor,
            double cachePurgeResizeFactor, AsyncUploadCache asyncUploadCache) {
        directory = new File(path);
        tmp = new File(tmpPath);
        LOG.info(
            "cachePurgeTrigFactor =[{}], cachePurgeResizeFactor =[{}],  " +
            "cachePurgeTrigFactorSize =[{}], cachePurgeResizeFactorSize =[{}]",
            new Object[] { cachePurgeTrigFactor, cachePurgeResizeFactor,
                (cachePurgeTrigFactor * maxSizeInBytes), 
                (cachePurgeResizeFactor * maxSizeInBytes) });
        cache = new LRUCache(maxSizeInBytes, cachePurgeTrigFactor, cachePurgeResizeFactor);
        this.asyncUploadCache = asyncUploadCache;
        initialization = CompletableFuture.runAsync(new CacheBuildJob(), task -> new Thread(task).start())
                .whenComplete((ignored, failure) -> {
                    cache.finishRestore();
                    if (failure != null) {
                        LOG.error("Could not initialize local cache at [{}]. Check access to the cache directory.",
                                directory, failure);
                    }
                });
    }

    void awaitInitialization(long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        initialization.get(timeout, unit);
    }

    /**
     * Store an item in the cache and return the input stream. If cache is in
     * purgeMode or file doesn't exists, inputstream from a
     * {@link TransientFileFactory#createTransientFile(String, String, File)} is
     * returned. Otherwise inputStream from cached file is returned. This method
     * doesn't close the incoming inputstream.
     * 
     * @param fileName the key of cache.
     * @param in {@link InputStream}
     * @return the (new) input stream.
     */
    public InputStream store(String fileName, final InputStream in)
            throws IOException {
        fileName = fileName.replace("\\", "/");
        File f = getFile(fileName);
        long length = 0;
        if (closed || !f.exists() || isInPurgeMode()) {
            OutputStream out = null;
            File transFile = null;
            try {
                TransientFileFactory tff = TransientFileFactory.getInstance();
                transFile = tff.createTransientFile("s3-", "tmp", tmp);
                out = new BufferedOutputStream(new FileOutputStream(transFile));
                length = IOUtils.copyLarge(in, out);
            } finally {
                IOUtils.closeQuietly(out);
            }
            fileAdmission.readLock().lock();
            try {
                if (!admitFile(fileName, transFile, f, length)) {
                    f = transFile;
                }
            } finally {
                fileAdmission.readLock().unlock();
            }
        } else {
            if (in instanceof BackendResourceAbortable) {
                ((BackendResourceAbortable) in).abort();
            }
            fileAdmission.readLock().lock();
            try {
                if (!closed) {
                    f.setLastModified(System.currentTimeMillis());
                    LOG.debug(
                        "file [{}]  exists. adding to local cache using inputstream.",
                        fileName);
                    cache.put(fileName, f.length());
                }
            } finally {
                fileAdmission.readLock().unlock();
            }
        }
        tryPurge();
        return new AutoClosingLazyFileInputStream(f);
    }

    /**
     * Store an item along with file in cache. Cache size is increased by
     * {@link File#length()} If file already exists in cache,
     * {@link File#setLastModified(long)} is updated with current time.
     * 
     * @param fileName the key of cache.
     * @param src file to be added to cache.
     */
    public File store(String fileName, final File src) {
        try {
            return store(fileName, src, false).getFile();
        } catch (IOException ioe) {
            LOG.warn("Exception in addding file [" + fileName + "] to local cache.", ioe);
        }
        return null;
    }

    /**
     * This method add file to {@link LocalCache} and tries that file can be
     * added to {@link AsyncUploadCache}. If file is added to
     * {@link AsyncUploadCache} successfully, it sets
     * {@link AsyncUploadCacheResult#setAsyncUpload(boolean)} to true.
     *
     * @param fileName name of the file.
     * @param src source file.
     * @param tryForAsyncUpload If true it tries to add fileName to
     *            {@link AsyncUploadCache}
     * @return {@link AsyncUploadCacheResult}. This method sets
     *         {@link AsyncUploadCacheResult#setAsyncUpload(boolean)} to true, if
     *         fileName is added to {@link AsyncUploadCache} successfully else
     *         it sets {@link AsyncUploadCacheResult#setAsyncUpload(boolean)} to
     *         false. {@link AsyncUploadCacheResult#getFile()} contains cached
     *         file, if it is added to {@link LocalCache} or original file.
     * @throws IOException
     */
    public AsyncUploadCacheResult store(String fileName, File src,
            boolean tryForAsyncUpload) throws IOException {
        fileName = fileName.replace("\\", "/");
        File dest = getFile(fileName);
        AsyncUploadCacheResult result = new AsyncUploadCacheResult();
        result.setFile(src);
        result.setAsyncUpload(false);
        boolean registering = false;
        fileAdmission.readLock().lock();
        try {
            if (closed) {
                return result;
            }
            if (tryForAsyncUpload) {
                // Protect the file while the pending upload is being recorded.
                registeringUploads.merge(fileName, 1, Integer::sum);
                registering = true;
            }
            boolean destExists = false;
            if ((destExists = dest.exists())
                || (src.exists() && !dest.exists() && !src.equals(dest)
                    && admitFile(fileName, src, dest, src.length()))) {
                if (destExists) {
                    dest.setLastModified(System.currentTimeMillis());
                    cache.put(fileName, dest.length());
                }
                LOG.debug("file [{}] moved to [{}] ", src.getAbsolutePath(), dest.getAbsolutePath());
                LOG.debug(
                    "file [{}]  exists= [{}] added to local cache, isLastModified [{}]",
                    new Object[] { dest.getAbsolutePath(), dest.exists(),
                        destExists });
            
                result.setFile(dest);
                if (tryForAsyncUpload) {
                    result.setAsyncUpload(asyncUploadCache.add(fileName).canAsyncUpload());
                }
            } else {
                LOG.info("file [{}] exists= [{}] not added to local cache.",
                    fileName, destExists);
            }
        } finally {
            if (registering) {
                registeringUploads.computeIfPresent(fileName, (name, count) -> count == 1 ? null : count - 1);
            }
            fileAdmission.readLock().unlock();
        }
        tryPurge();
        return result;
    }
    /**
     * Return the inputstream from from cache, or null if not in the cache.
     * 
     * @param fileName name of file.
     * @return  stream or null.
     */
    public InputStream getIfStored(String fileName) throws IOException {
        File file = getFileIfStored(fileName);
        return file == null ? null : new AutoClosingLazyFileInputStream(file);
    }

    public File getFileIfStored(String fileName) throws IOException {
        fileName = fileName.replace("\\", "/");
        File f = getFile(fileName);
        long diff = (System.currentTimeMillis() - cacheMissDuration.get()) / 1000;
        // logged at 5 minute interval minimum
        if (diff > 5 * 60) {
            LOG.info("local cache misses [{}] in [{}] sec", new Object[] {
                cacheMissCounter.getAndSet(0), diff });
            cacheMissDuration.set(System.currentTimeMillis());
        }
        
        // return file in purge mode = true and file present in asyncUploadCache
        // as asyncUploadCache's files will be not be deleted in cache purge.
        if (!f.exists() || (isInPurgeMode() && !asyncUploadCache.hasEntry(fileName, false))) {
            LOG.debug(
                "getFileIfStored returned: purgeMode=[{}], file=[{}] exists=[{}]",
                new Object[] { isInPurgeMode(), f.getAbsolutePath(), f.exists() });
            cacheMissCounter.incrementAndGet();
            return null;
        } else {
            // touch entry in LRU caches
            f.setLastModified(System.currentTimeMillis());
            cache.recordAccess(fileName, f);
            return f;
        }
    }

    /**
     * Delete file from cache. Size of cache is reduced by file length. The
     * method is no-op if file doesn't exist in cache.
     * 
     * @param fileName file name that need to be removed from cache.
     */
    public void delete(String fileName) {
        if (isInPurgeMode()) {
            LOG.debug("purgeMode true :delete returned");
            return;
        }
        fileName = fileName.replace("\\", "/");
        cache.remove(fileName);
    }

    /**
     * Returns length of file if exists in cache else returns null.
     * @param fileName name of the file.
     */
    public Long getFileLength(String fileName) {
        Long length = null;
        try {
            length = cache.get(fileName);
            if( length == null ) {
                File f = getFileIfStored(fileName);
                if (f != null) {
                    length = f.length();
                }
            }
        } catch (IOException ignore) {

        }
        return length;
    }

    /**
     * Stop background cache changes and retry previously failed deletions.
     */
    public void close() {
        LOG.debug("close");
        closed = true;
        fileAdmission.writeLock().lock();
        try {
            synchronized (cache) {
                // Wait for active admission and deletion before the directory can be reused.
                deleteOldFiles();
            }
        } finally {
            fileAdmission.writeLock().unlock();
        }
    }

    private boolean admitFile(String name, File source, File destination, long length) {
        if (closed || purgeMode) {
            return false;
        }
        synchronized (cache) {
            File parent = destination.getParentFile();
            if (purgeMode || !cache.canAdmitFile(length)
                    || (!parent.exists() && !parent.mkdirs()) || !source.renameTo(destination)) {
                return false;
            }
            // A purge scheduled during the rename must see the new file in the index.
            cache.registerFile(name, length);
            return true;
        }
    }

    /**
     * Return true if cache is in purge mode else return false.
     */
    synchronized boolean isInPurgeMode() {
        return purgeMode;
    }

    /**
     * Set purge mode. If set to true all cache operation will be no-op. If set
     * to false, all operations to cache are available.
     * 
     * @param purgeMode purge mode
     */
    synchronized void setPurgeMode(final boolean purgeMode) {
        this.purgeMode = purgeMode;
    }

    File getFile(final String fileName) {
        return new File(directory, fileName);
    }

    private void deleteOldFiles() {
        int initialSize = toBeDeleted.size();
        int count = 0;
        for (String fileName : new ArrayList<String>(toBeDeleted)) {
            fileName = fileName.replace("\\", "/");
            if( cache.remove(fileName) != null) {
                count++;
            }
        }
        LOG.info("deleted [{}]/[{}] files.", count, initialSize);
    }

    /**
     * This method tries to delete a file. If it is not able to delete file due
     * to any reason, it add it toBeDeleted list.
     * 
     * @param fileName name of the file which will be deleted.
     * @return true if this method deletes file successfuly else return false.
     */
    boolean tryDelete(final String fileName) {
        LOG.debug("try deleting file [{}]", fileName);
        File f = getFile(fileName);
        if (f.exists() && f.delete()) {
            LOG.info("File [{}]  deleted successfully", f.getAbsolutePath());
            toBeDeleted.remove(fileName);
            while (true) {
                f = f.getParentFile();
                if (f.equals(directory) || f.list().length > 0) {
                    break;
                }
                // delete empty parent folders (except the main directory)
                f.delete();
            }
            return true;
        } else if (f.exists()) {
            LOG.info("not able to delete file [{}]", f.getAbsolutePath());
            toBeDeleted.add(fileName);
            return false;
        }
        return true;
    }

    static int maxSizeElements(final long bytes) {
        // after a CQ installation, the average item in
        // the data store is about 52 KB
        int count = (int) (bytes / 65535);
        count = Math.max(1024, count);
        count = Math.min(64 * 1024, count);
        return count;
    }
    
    /**
     * This method tries purging of local cache. It checks if local cache
     * has exceeded the defined limit then it triggers purge cache job in a
     * seperate thread.
     */
    synchronized void tryPurge() {
        if (closed) {
            return;
        }
        if (!isInPurgeMode()
            && cache.currentSizeInBytes > cache.cachePurgeTrigSize) {
            setPurgeMode(true);
            LOG.info(
                "cache.entries = [{}], currentSizeInBytes=[{}]  exceeds cachePurgeTrigSize=[{}]",
                new Object[] { cache.size(), cache.currentSizeInBytes,
                    cache.cachePurgeTrigSize });
            new Thread(new PurgeJob()).start();
        } else {
            LOG.debug(
                "currentSizeInBytes=[{}],cachePurgeTrigSize=[{}], isInPurgeMode =[{}]",
                new Object[] { cache.currentSizeInBytes,
                    cache.cachePurgeTrigSize, isInPurgeMode() });
        }
    }

    /**
     * A LRU based extension {@link LinkedHashMap}. The key is file name and
     * value is length of file.
     */
    private class LRUCache extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;

        volatile long currentSizeInBytes;

        private Map<String, Long> pendingRestore = new HashMap<>();
        private Set<String> startupRemovals = new HashSet<>();
        private long pendingRestoreSize;

        final long maxSizeInBytes;

        final long cachePurgeResize;
        
        final long cachePurgeTrigSize;

        LRUCache(final long maxSizeInBytes,
                final double cachePurgeTrigFactor,
                final double cachePurgeResizeFactor) {
            super(maxSizeElements(maxSizeInBytes), (float) 0.75, true);
            this.maxSizeInBytes = maxSizeInBytes;
            this.cachePurgeTrigSize = new Double(cachePurgeTrigFactor
                * maxSizeInBytes).longValue();
            this.cachePurgeResize = new Double(cachePurgeResizeFactor
                * maxSizeInBytes).longValue();
        }

        /**
         * Overridden {@link Map#remove(Object)} to delete corresponding file
         * from file system.
         */
        @Override
        public synchronized Long remove(final Object key) {
            String fileName = (String) key;
            fileName = fileName.replace("\\", "/");
            try {
                // not removing file from local cache, if there is in progress
                // async upload on it.
                if (registeringUploads.containsKey(fileName) || asyncUploadCache.hasEntry(fileName, false)) {
                    LOG.info(
                        "AsyncUploadCache upload contains file [{}]. Not removing it from LocalCache.",
                        fileName);
                    return null;
                }
            } catch (IOException e) {
                LOG.debug("error: ", e);
                return null;
            }
            Long flength = null;
            if (tryDelete(fileName)) {
                forgetRestoredFile(fileName);
                flength = super.remove(key);
                if (flength != null) {
                    LOG.debug("cache entry [{}], with size [{}] removed.",
                        fileName, flength);
                    currentSizeInBytes -= flength.longValue();
                }
            } else if (!getFile(fileName).exists()) {
                // second attempt. remove from cache if file doesn't exists
                forgetRestoredFile(fileName);
                flength = super.remove(key);
                if (flength != null) {
                    LOG.debug(
                        "file not exists. cache entry [{}], with size [{}] removed.",
                        fileName, flength);
                    currentSizeInBytes -= flength.longValue();
                }
            } else {
                LOG.info("not able to remove cache entry [{}], size [{}]", key,
                    super.get(key));
            }
            return flength;
        }

        @Override
        public Long put(final String fileName, final Long value) {
            if (closed || purgeMode) {
                return null;
            }
            synchronized (this) {
                if (closed || purgeMode) {
                    return null;
                }
                return registerFile(fileName.replace('\\', '/'), value);
            }
        }

        private Long registerFile(String name, long size) {
            Long previousSize = super.get(name);
            if (previousSize == null) {
                return insert(name, size);
            }
            toBeDeleted.remove(name);
            return previousSize;
        }
        
        synchronized boolean stageRestore(String name, long size) {
            if (closed || containsKey(name) || startupRemovals.contains(name)
                    || pendingRestore.putIfAbsent(name, size) != null) {
                return false;
            }
            pendingRestoreSize += size;
            return true;
        }

        synchronized void restore(List<CacheFile> files) {
            if (closed || pendingRestore.isEmpty()) {
                return;
            }
            // Restoring a file is not an access. Evict it before files used during startup.
            Map<String, Long> foreground = new LinkedHashMap<>(this);
            super.clear();
            for (CacheFile entry : files) {
                Long size = removePendingRestore(entry.name());
                if (size != null) {
                    currentSizeInBytes += size;
                    super.put(entry.name(), size);
                }
            }
            foreground.forEach((name, size) -> super.put(name, size));
        }

        private void forgetRestoredFile(String name) {
            if (pendingRestore != null) {
                // The scanner may have read the file's metadata before this deletion.
                startupRemovals.add(name);
                removePendingRestore(name);
            }
        }

        private Long removePendingRestore(String name) {
            Long size = pendingRestore == null ? null : pendingRestore.remove(name);
            if (size != null) {
                pendingRestoreSize -= size;
            }
            return size;
        }

        synchronized void finishRestore() {
            pendingRestore = null;
            startupRemovals = null;
            pendingRestoreSize = 0;
        }

        void recordAccess(String fileName, File file) {
            if (!purgeMode) {
                synchronized (this) {
                    if (!purgeMode && super.get(fileName) == null && !initialization.isDone() && file.isFile()) {
                        insert(fileName, file.length());
                    }
                }
            }
        }

        private Long insert(String fileName, Long length) {
            removePendingRestore(fileName);
            currentSizeInBytes += length;
            return super.put(fileName, length);
        }

        @Override
        public Long get(Object key) {
            if( isInPurgeMode()) {
                LOG.debug("cache is purge mode: get is no-op");
                return null;
            }
            synchronized (this) {
                return super.get(key);
            }
        }
        
        /**
         * This method check if cache can admit file of given length. 
         * @param length length of file.
         * @return true if cache size + length is less than maxSize.
         */
        synchronized boolean canAdmitFile(final long length) {
            return !closed && currentSizeInBytes + pendingRestoreSize + length < maxSizeInBytes;
        }
    }

    /**
     * This class performs purging of local cache. It implements
     * {@link Runnable} and should be invoked in a separate thread.
     */
    private class PurgeJob implements Runnable {
        public PurgeJob() {
            // TODO Auto-generated constructor stub
        }

        /**
         * This method purges local cache till its size is less than
         * cacheResizefactor * maxSize
         */
        @Override
        public void run() {
            synchronized (cache) {
                try {
                    if (closed) {
                        return;
                    }
                    // first try to delete toBeDeleted files
                    int initialSize = cache.size();
                    LOG.info(" cache purge job started. initial cache entries = [{}]", initialSize);
                    for (String fileName : new ArrayList<String>(toBeDeleted)) {
                        if (closed) {
                            return;
                        }
                        cache.remove(fileName);
                    }
                    int skipCount = 0;
                    Iterator<Map.Entry<String, Long>> itr = cache.entrySet().iterator();
                    while (!closed && itr.hasNext()) {
                        Map.Entry<String, Long> entry = itr.next();
                        if (entry.getKey() != null) {
                            if (cache.currentSizeInBytes > cache.cachePurgeResize) {
                                if (cache.remove(entry.getKey()) != null) {
                                    itr = cache.entrySet().iterator();
                                    for (int i = 0; i < skipCount && itr.hasNext(); i++) {
                                        itr.next();
                                    }
                                } else {
                                    skipCount++;
                                }
                            } else {
                                break;
                            }
                        }
                    }
                    LOG.info(
                        " cache purge job completed: cleaned [{}] files and currentSizeInBytes = [{}]",
                        (initialSize - cache.size()), cache.currentSizeInBytes);
                } catch (Exception e) {
                    LOG.error("error in purge jobs:", e);
                } finally {
                    // A startup registration waiting for this lock can trigger another purge.
                    setPurgeMode(false);
                }
            }
        }
    }
    
    BasicFileAttributes readCacheFileAttributes(File file) throws IOException {
        return Files.readAttributes(file.toPath(), BasicFileAttributes.class);
    }

    private record CacheFile(String name, FileTime lastModified) {}

    /**
     * This class implements {@link Runnable} interface to build LRU cache
     * asynchronously.
     */
    private class CacheBuildJob implements Runnable {

        
        public void run() {
            if (closed) {
                return;
            }
            long startTime = System.currentTimeMillis();
            List<File> allFiles;
            try (Stream<File> files = FileUtils.streamFiles(directory, true, (String[]) null)) {
                allFiles = files.takeWhile(file -> !closed).toList();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (closed) {
                return;
            }
            long t1 = System.currentTimeMillis();
            LOG.debug("Time taken to recursive [{}] took [{}] sec",
                allFiles.size(), ((t1 - startTime) / 1000));

            String dataStorePath = directory.getAbsolutePath();
            // convert to java path format
            dataStorePath = dataStorePath.replace("\\", "/");
            LOG.info("directoryPath = " + dataStorePath);

            String tmpPath = tmp.getAbsolutePath();
            tmpPath = tmpPath.replace("\\", "/");
            LOG.debug("tmp path [{}]", tmpPath); 
            long time = System.currentTimeMillis();
            List<CacheFile> files = new ArrayList<>();
            int count = 0;
            RuntimeException scanFailure = null;
            for (File f : allFiles) {
                if (closed) {
                    return;
                }
                try {
                    String name = f.getPath();
                    String filePath = f.getAbsolutePath();
                    // convert to java path format
                    name = name.replace("\\", "/");
                    filePath = filePath.replace("\\", "/");
                    // skipped any temp file
                    if(filePath.startsWith(tmpPath) ) {
                        LOG.info    ("tmp file [{}] skipped ", filePath);
                        continue;
                    }
                    if (filePath.startsWith(dataStorePath)) {
                        name = filePath.substring(dataStorePath.length());
                    }
                    if (name.startsWith("/") || name.startsWith("\\")) {
                        name = name.substring(1);
                    }
                    BasicFileAttributes attributes = readCacheFileAttributes(f);
                    if (attributes.isRegularFile() && cache.stageRestore(name, attributes.size())) {
                        files.add(new CacheFile(name, attributes.lastModifiedTime()));
                    }
                    count++;
                    long now = System.currentTimeMillis();
                    if (now > time + 10000) {
                        LOG.info("Processed {" + (count) + "}/{" + allFiles.size() + "}");
                        time = now;
                    }
                } catch (IOException e) {
                    LOG.debug("Could not read attributes of cache file [{}]", f, e);
                } catch (RuntimeException e) {
                    scanFailure = e;
                    break;
                }
            }
            // Keep completed work even when reading a later file fails.
            files.sort(Comparator.comparing(CacheFile::lastModified));
            cache.restore(files);
            tryPurge();
            if (scanFailure != null) {
                throw scanFailure;
            }
            LOG.debug(
                "Processed [{}]/[{}], currentSizeInBytes = [{}], maxSizeInBytes = [{}], cache.filecount = [{}]",
                new Object[] { count, allFiles.size(),
                    cache.currentSizeInBytes, cache.maxSizeInBytes,
                    cache.size() });
            long t3 = System.currentTimeMillis();
            LOG.info("Time to build cache of  [{}] files took [{}] sec",
                allFiles.size(), ((t3 - startTime) / 1000));
        }
    }
}

