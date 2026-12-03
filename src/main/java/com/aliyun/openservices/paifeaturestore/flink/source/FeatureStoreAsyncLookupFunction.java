package com.aliyun.openservices.paifeaturestore.flink.source;

import com.aliyun.openservices.paifeaturestore.FeatureStoreClient;
import com.aliyun.openservices.paifeaturestore.api.ApiClient;
import com.aliyun.openservices.paifeaturestore.api.Configuration;
import com.aliyun.openservices.paifeaturestore.domain.FeatureResult;
import com.aliyun.openservices.paifeaturestore.domain.FeatureView;
import com.aliyun.openservices.paifeaturestore.domain.Project;
import com.aliyun.tea.utils.StringUtils;
import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarCharType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class FeatureStoreAsyncLookupFunction extends RichAsyncFunction<RowData, RowData>   implements ResultTypeQueryable<RowData> {
    private static final Logger LOG = LoggerFactory.getLogger(FeatureStoreAsyncLookupFunction.class);
    public static final int DEFAULT_LOOKUP_THREAD_POOL_SIZE = 16;
    private String regionId;

    private String accessId;

    private String accessKey;

    private String project;

    private String featureViewName;

    private String username;

    private String password;

    private String host = null;

    private boolean usePublicAddress = false;

    private boolean usePrivateLink = false;

    private Long cacheSize;

    private Long cacheTime;

    private int lookupThreadPoolSize;
    private transient FeatureStoreClient featureStoreClient;

    private transient FeatureView featureView;
    transient AsyncCache<String, RowData> cache; // Package-private for cache failure tests.
    transient ExecutorService lookupExecutor; // Package-private for lifecycle tests.
    private transient LookupMetricsLogger metricsLogger;

    protected InternalTypeInfo rowTypeInfo;

    private LogicalType primaryKeyLogicalType;

    private List<String> fieldNames;

    private List<LogicalType> fieldTypes;
    private String primaryKeyColumn;
    public FeatureStoreAsyncLookupFunction(String regionId, String accessId, String accessKey, String project, String featureViewName, String username, String password, String host, boolean usePublicAddress, boolean usePrivateLink, Long cacheSize, Long cacheTime, int lookupThreadPoolSize, TableSchema tableSchema) {
        if (lookupThreadPoolSize <= 0) {
            throw new IllegalArgumentException("lookupThreadPoolSize must be positive, got: " + lookupThreadPoolSize);
        }
        this.regionId = regionId;
        this.accessId = accessId;
        this.accessKey = accessKey;
        this.project = project;
        this.featureViewName = featureViewName;
        this.username = username;
        this.password = password;
        this.host = host;
        this.usePublicAddress = usePublicAddress;
        this.usePrivateLink = usePrivateLink;
        this.cacheSize = cacheSize;
        this.cacheTime = cacheTime;
        this.lookupThreadPoolSize = lookupThreadPoolSize;
        this.fieldNames = Arrays.asList(tableSchema.getFieldNames());
        if (tableSchema.getPrimaryKey().isPresent()) {
            List<String> primaryKeyColumns = tableSchema.getPrimaryKey().get().getColumns();
            LOG.info("Primary Key Columns: {}", primaryKeyColumns);
            if (primaryKeyColumns.size() != 1) {
                throw new RuntimeException("Primary Key Columns size must be 1");
            }

            this.primaryKeyColumn = primaryKeyColumns.get(0);
            for (String pkColumn : primaryKeyColumns) {
                DataType columnType = tableSchema.getTableColumn(pkColumn).get().getType();
                this.primaryKeyLogicalType = columnType.getLogicalType();
                break;
            }
        } else {
            throw new RuntimeException("Primary Key Columns not found");
        }

        this.fieldTypes = new ArrayList<>(this.fieldNames.size());
        for (int i = 0; i < this.fieldNames.size(); i++) {
            fieldTypes.add(tableSchema.getTableColumn(fieldNames.get(i)).get().getType().getLogicalType());
        }
        this.rowTypeInfo = InternalTypeInfo.of(tableSchema.toRowDataType().getLogicalType());
    }

    void initializeFeatureView() {
        if (this.featureStoreClient == null || this.featureView == null) {
            Configuration configuration = new Configuration(regionId, accessId, accessKey, project);
            if (!StringUtils.isEmpty(host)) {
                configuration.setDomain(host);
            }
            configuration.setPassword(password);
            configuration.setUsername(username);
            configuration.setUsePrivateLink(usePrivateLink);

            ApiClient client = null;
            try {
                client = new ApiClient(configuration);
                this.featureStoreClient = new FeatureStoreClient(client, usePublicAddress);
                Project project1 =  this.featureStoreClient.getProject(project);
                if (null == project1) {
                    throw new RuntimeException(String.format("project:%s, not found", project));
                }
                this.featureView = project1.getFeatureView(featureViewName);
                if (null == featureView) {
                    throw new RuntimeException(String.format("featureview:%s, not found", featureViewName));
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        this.initializeFeatureView();
        int subtask;
        try {
            subtask = getRuntimeContext().getIndexOfThisSubtask();
        } catch (IllegalStateException e) {
            // Standalone unit tests do not initialize the Flink runtime context.
            subtask = -1;
        }
        this.metricsLogger = createMetricsLogger(subtask);
        this.lookupExecutor = createLookupExecutor(subtask);
        this.cache = Caffeine.newBuilder()
                .maximumSize(cacheSize)
                .expireAfterWrite(cacheTime, TimeUnit.SECONDS)
                .executor(Runnable::run)
                .buildAsync();
    }

    ExecutorService createLookupExecutor(int subtask) {
        final AtomicInteger threadSeq = new AtomicInteger(1);
        final String prefix = "featurestore-lookup-" + featureViewName + "-subtask-" + subtask + "-";
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable, prefix + threadSeq.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        };
        return new ThreadPoolExecutor(
                lookupThreadPoolSize,
                lookupThreadPoolSize,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                threadFactory);
    }

    LookupMetricsLogger createMetricsLogger(int subtask) {
        return new LookupMetricsLogger(featureViewName, subtask);
    }

    @Override
    public void close() throws Exception {
        try {
            if (lookupExecutor != null) {
                lookupExecutor.shutdownNow();
            }
        } finally {
            try {
                if (metricsLogger != null) {
                    metricsLogger.shutdown();
                }
            } finally {
                super.close();
            }
        }
    }
    FeatureResult getOnlineFeatures(String joinId) throws Exception {
        return featureView.getOnlineFeatures(new String[]{joinId});
    }

    String getEntityJoinId() {
        return featureView.getFeatureEntity().getFeatureEntity().getFeatureEntityJoinid();
    }

    /**
     * 从 Feature Store 查询数据的核心逻辑 (被缓存加载器调用)
     * @param joinId 查询的主键
     * @return 查询到的 RowData，如果未找到则返回 null
     */
    private RowData lookupFromFeatureStore(String joinId, LookupLoadMetrics load) {
        LOG.debug("Cache miss, looking up from FeatureStore for joinId: {}", joinId);
        load.queueWaitNs = System.nanoTime() - load.submitNs;
        try {
            FeatureResult featureResult;
            long fetchStartNs = System.nanoTime();
            try {
                featureResult = getOnlineFeatures(joinId);
            } finally {
                load.fetchNs = System.nanoTime() - fetchStartNs;
            }

            if (featureResult != null && featureResult.getFeatureData().size() > 0) {
                long convertStartNs = System.nanoTime();
                try {
                    featureResult.next();
                    GenericRowData resultRow = new GenericRowData(fieldNames.size());
                    for (int i = 0; i < fieldNames.size(); i++) {
                        String fieldName = fieldNames.get(i);
                        if (fieldName.equals(this.primaryKeyColumn)) { // primary key
                            String entityJoinId = getEntityJoinId();
                            switch (featureResult.getType(entityJoinId)) {
                                case FS_INT64:
                                    resultRow.setField(i, featureResult.getLong(entityJoinId));
                                    break;
                                case FS_STRING:
                                    resultRow.setField(i, StringData.fromString(featureResult.getString(entityJoinId)));
                                    break;
                                case FS_INT32:
                                    resultRow.setField(i, featureResult.getInt(entityJoinId));
                                    break;
                                default:
                                    LOG.error("joinId:{},primary key type not support: {}", joinId, featureResult.getType(entityJoinId));
                                    break;
                            }
                        } else {
                            if (featureResult.isNull(fieldName)) {
                                resultRow.setField(i, null);
                            } else {
                                if (this.fieldTypes.get(i) instanceof CharType || this.fieldTypes.get(i) instanceof VarCharType) {
                                    resultRow.setField(i, StringData.fromString(featureResult.getString(fieldName)));
                                } else if (this.fieldTypes.get(i) instanceof BigIntType) {
                                    resultRow.setField(i, featureResult.getLong(fieldName));
                                } else if (this.fieldTypes.get(i) instanceof IntType) {
                                    resultRow.setField(i, featureResult.getInt(fieldName));
                                } else if (this.fieldTypes.get(i) instanceof FloatType) {
                                    resultRow.setField(i, featureResult.getFloat(fieldName));
                                } else if (this.fieldTypes.get(i) instanceof DoubleType) {
                                    resultRow.setField(i, featureResult.getDouble(fieldName));
                                } else if (this.fieldTypes.get(i) instanceof BooleanType) {
                                    resultRow.setField(i, featureResult.getBoolean(fieldName));
                                } else if (this.fieldTypes.get(i) instanceof ArrayType) {
                                    LogicalType fieldType = this.fieldTypes.get(i);
                                    Object arrayObject = featureResult.getObject(fieldName);
                                    if (arrayObject instanceof java.util.List) {
                                        java.util.List<?> list = (java.util.List<?>) arrayObject;
                                        LogicalType elementType = ((ArrayType) fieldType).getElementType();
                                        if (elementType instanceof VarCharType || elementType instanceof CharType) {
                                            Object[] stringDataArray = list.stream()
                                                    .map(obj -> StringData.fromString(obj.toString()))
                                                    .toArray();
                                            resultRow.setField(i, new GenericArrayData(stringDataArray));
                                        } else {
                                            // 对于其他元素类型（如INT, BIGINT等），可以直接 toArray()
                                            // 因为它们的Java包装类型 (Integer, Long) 可以被 Flink 内部正确处理
                                            resultRow.setField(i, new GenericArrayData(list.toArray()));
                                        }

                                    } else if (arrayObject.getClass().isArray()) {
                                        // 如果返回的是原生数组 Object[]
                                        resultRow.setField(i, new GenericArrayData((Object[]) arrayObject));
                                    } else {
                                        // 处理未预期的类型
                                        throw new IllegalArgumentException("Unsupported type for ArrayData conversion: " + arrayObject.getClass().getName());
                                    }
                                } else {
                                    LOG.debug("joinId:{},field: {}, type:{}, " , joinId, fieldName, this.fieldTypes.get(i));
                                    resultRow.setField(i, featureResult.getObject(fieldName));
                                }
                            }
                        }
                    }
                    LOG.debug("Found result for joinId: {}, result: {}", joinId, resultRow);
                    return resultRow;
                } finally {
                    load.convertNs = System.nanoTime() - convertStartNs;
                }
            } else {
                // Null and exceptional results are evicted by AsyncCache, as before.
                LOG.debug("No result found in FeatureStore for joinId: {}", joinId);
                return null;
            }
        } catch (Exception e) {
            // Errors are logged once by the rate-limited completion callback.
            throw new RuntimeException(e);
        }
    }

    private String getJoinId(RowData input) {
        if (input == null || input.isNullAt(0)) return null;
        if (this.primaryKeyLogicalType instanceof BigIntType) {
            return String.valueOf(input.getLong(0));
        } else if (this.primaryKeyLogicalType instanceof VarCharType || this.primaryKeyLogicalType instanceof CharType) {
            return input.getString(0).toString();
        } else if (this.primaryKeyLogicalType instanceof IntType) {
            return String.valueOf(input.getInt(0));
        }
        return null;
    }

    @Override
    public void asyncInvoke(RowData input, ResultFuture<RowData> resultFuture) throws Exception {
        final long invokeStartNs = System.nanoTime();
        final LookupMetricsLogger requestMetrics = metricsLogger;
        String joinId = getJoinId(input);
        if (joinId == null) {
            requestMetrics.recordNullKey();
            resultFuture.complete(Collections.emptyList());
            return;
        }
        requestMetrics.beginRequest();
        try {
            final LookupLoadMetrics[] loadRef = new LookupLoadMetrics[1];
            CompletableFuture<RowData> future = cache.get(joinId, (key, ignoredExecutor) -> {
                LookupLoadMetrics load = new LookupLoadMetrics(System.nanoTime());
                loadRef[0] = load;
                return CompletableFuture.supplyAsync(() -> lookupFromFeatureStore(key, load), lookupExecutor);
            });
            final long invokeNanos = System.nanoTime() - invokeStartNs;
            final LookupMetricsLogger.RequestType type;
            if (loadRef[0] != null) {
                type = LookupMetricsLogger.RequestType.CACHE_MISS;
            } else if (!future.isDone()) {
                type = LookupMetricsLogger.RequestType.IN_FLIGHT_HIT;
            } else if (future.isCompletedExceptionally() || future.isCancelled() || future.join() == null) {
                // Caffeine can expose a terminal null/error future shortly before
                // its eviction callback removes it. This is not a cache hit.
                type = LookupMetricsLogger.RequestType.EVICTING;
            } else {
                type = LookupMetricsLogger.RequestType.CACHE_HIT;
            }
            future.whenComplete((resultRow, throwable) -> {
                long completeStartNs = System.nanoTime();
                Throwable deliveryError = null;
                try {
                    if (throwable != null || resultRow == null) {
                        resultFuture.complete(Collections.emptyList());
                    } else {
                        resultFuture.complete(Collections.singletonList(resultRow));
                    }
                } catch (RuntimeException | Error e) {
                    deliveryError = e;
                    throw e;
                } finally {
                    long endNs = System.nanoTime();
                    Throwable error = throwable != null ? throwable : deliveryError;
                    LookupMetricsLogger.Status status = error != null
                            ? LookupMetricsLogger.Status.ERROR
                            : resultRow != null ? LookupMetricsLogger.Status.FOUND
                            : LookupMetricsLogger.Status.NOT_FOUND;
                    requestMetrics.completeRequest(type, status, loadRef[0], invokeNanos,
                            endNs - completeStartNs, endNs - invokeStartNs, joinId, error);
                }
            });
        } catch (RuntimeException | Error e) {
            long elapsedNanos = System.nanoTime() - invokeStartNs;
            requestMetrics.completeRequest(LookupMetricsLogger.RequestType.UNKNOWN,
                    LookupMetricsLogger.Status.ERROR, null, elapsedNanos, 0L,
                    elapsedNanos, joinId, e);
            throw e;
        }
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return this.rowTypeInfo;
    }
}
