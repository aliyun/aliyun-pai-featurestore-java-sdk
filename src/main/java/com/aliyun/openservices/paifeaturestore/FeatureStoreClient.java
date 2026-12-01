package com.aliyun.openservices.paifeaturestore;

import com.aliyun.openservices.paifeaturestore.api.ApiClient;
import com.aliyun.openservices.paifeaturestore.api.Configuration;
import com.aliyun.openservices.paifeaturestore.api.ListProjectResponse;
import com.aliyun.openservices.paifeaturestore.datasource.FeatureDBClient;
import com.aliyun.openservices.paifeaturestore.datasource.HologresFactory;
import com.aliyun.openservices.paifeaturestore.domain.LLMConfig;
import com.aliyun.openservices.paifeaturestore.domain.Project;
import com.aliyun.openservices.paifeaturestore.model.*;
import com.aliyun.paifeaturestore20230621.models.ListLLMConfigsRequest;
import com.aliyun.paifeaturestore20230621.models.ListLLMConfigsResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListLLMConfigsResponseBody.ListLLMConfigsResponseBodyLLMConfigs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/* This class is a yes operation. FeatureStore is a FS client to be configured.*/
public class FeatureStoreClient {
    public static Logger logger = LoggerFactory.getLogger(FeatureStoreClient.class);

    private final ApiClient apiClient;
    private final boolean usePublicAddress;
    private final boolean loadProjects;

    private Map<String, Project> projects = new ConcurrentHashMap<>();

    private volatile boolean loopData = true;
    ScheduledExecutorService scheduledThreadPool = null;

    public FeatureStoreClient(ApiClient apiClient, boolean usePublicAddress, boolean loopData ) throws Exception {
        this(apiClient, usePublicAddress, loopData, true);
    }

    private FeatureStoreClient(ApiClient apiClient, boolean usePublicAddress, boolean loopData, boolean loadProjects)
            throws Exception {
        this.apiClient = apiClient;
        this.usePublicAddress = usePublicAddress;
        this.loadProjects = loadProjects;
        this.apiClient.getInstanceApi().getInstance();
        if (loadProjects) {
            this.loadProjectData(usePublicAddress);
        }
        if (loopData) {
            this.scheduledThreadPool = Executors.newScheduledThreadPool(1, new ThreadFactory() {
                private final String namePrefix = "FeatureStore-Reloader-";
                private int threadNum = 1;
                @Override
                public Thread newThread(Runnable r) {
                    Thread t = new Thread(r, namePrefix + threadNum++);
                    t.setDaemon(true);
                    return t;
                }
            });
            LoadProjectWorker worker = new LoadProjectWorker(this, usePublicAddress);
            scheduledThreadPool.scheduleWithFixedDelay(worker, 60, 60, TimeUnit.SECONDS);
        }
        this.loopData = loopData;
    }
    public FeatureStoreClient(ApiClient apiClient, boolean usePublicAddress ) throws Exception {
        this(apiClient, usePublicAddress, true);
    }

    public FeatureStoreClient(ApiClient apiClient ) throws Exception {
        this(apiClient, false, true);
    }

    /** Creates a client for registered LLM configurations without loading project metadata. */
    public static FeatureStoreClient forLLMConfigs(ApiClient apiClient, boolean usePublicAddress) throws Exception {
        return new FeatureStoreClient(apiClient, usePublicAddress, false, false);
    }

    private static class LoadProjectWorker implements Runnable {

        FeatureStoreClient featureStoreClient;
        boolean usePublicAddress ;

        public LoadProjectWorker(FeatureStoreClient client, boolean usePublicAddress) {
            this.featureStoreClient = client;
            this.usePublicAddress = usePublicAddress;
        }

        @Override
        public void run() {
            try {
                this.featureStoreClient.loadProjectData(usePublicAddress);
            } catch (InterruptedException e) {
                logger.info("LoadProjectWorker was interrupted, shutting down.");
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                logger.error("load project data failed with an unexpected error", e);
            }
        }
    }

    /**
     * load data from fs server
     * @throws Exception
     */
    private void loadProjectData(boolean usePublicAddress) throws Exception {
        AK ak = new AK();
        ak.setAccessId(this.apiClient.getConfiguration().getConfig().getAccessKeyId());
        ak.setAccessKey(this.apiClient.getConfiguration().getConfig().getAccessKeySecret());

        Map<String, Project> projectMap = new HashMap<>();

        ListProjectResponse listProjectResponse = this.apiClient.getFsProjectApi().ListProjects();

        for( com.aliyun.openservices.paifeaturestore.model.Project project : listProjectResponse.getProjects()) {

            Datasource datasource = this.apiClient.getDatasourceApi().getDatasourceById(project.getOnlineDatasourceId());
            datasource.setAk(ak);
            project.setOnlineDataSource(datasource);

            Datasource offlineDatasource = this.apiClient.getDatasourceApi().getDatasourceById(project.getOfflineDatasourceId());
            offlineDatasource.setAk(ak);
            project.setOfflineDataSource(offlineDatasource);

            project.createSignature(this.apiClient.getConfiguration().getUsername(), this.apiClient.getConfiguration().getPassword());
            Project domainProject = new Project(project,usePublicAddress);

            domainProject.setUsePublicAddress(usePublicAddress);

            Datasource featureDBDataSource = this.apiClient.getDatasourceApi().getFeatureDBDatasource(offlineDatasource.getWorkspaceId());
            if (featureDBDataSource != null) {
                domainProject.registerFeatrueDB(featureDBDataSource);
            }

            domainProject.setApiClient(this.apiClient);
            projectMap.put(project.getProjectName(), domainProject);

        }

        if (projectMap.size() > 0) {
            for (Map.Entry<String, Project> entry : projectMap.entrySet()) {
                this.projects.put(entry.getKey(), entry.getValue());
            }
        }
    }

    public Project getProject(String name) {
        return this.projects.get(name);
    }

    /** Finds a registered configuration by its exact name. Reuse the returned handle for inference. */
    public LLMConfig getLLMConfig(String name) throws Exception {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("LLM configuration name is required");
        }
        Configuration configuration = apiClient.getConfiguration();
        String username = configuration.getUsername();
        String password = configuration.getPassword();
        if (username == null || username.isEmpty() || password == null || password.isEmpty()) {
            throw new IllegalStateException("Configure the FeatureDB username and password before using LLM configurations");
        }
        String signature = Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        String instanceId = apiClient.getInstanceId();
        final int pageSize = 100;
        ListLLMConfigsRequest request = new ListLLMConfigsRequest().setName(name).setPageSize(pageSize);
        for (int page = 1; ; page++) {
            request.setPageNumber(page);
            ListLLMConfigsResponseBody body = apiClient.getClient().listLLMConfigs(instanceId, request).getBody();
            if (body == null) {
                throw new IllegalStateException("FeatureStore returned no LLM configuration response");
            }
            List<ListLLMConfigsResponseBodyLLMConfigs> configs = body.getLLMConfigs();
            if (configs == null || configs.isEmpty()) {
                break;
            }
            for (ListLLMConfigsResponseBodyLLMConfigs config : configs) {
                if (!name.equals(config.getName())) {
                    continue;
                }
                String workspaceId = config.getWorkspaceId();
                if (workspaceId == null || workspaceId.isEmpty()) {
                    throw new IllegalStateException("LLM configuration has no workspace: " + name);
                }
                Datasource datasource = apiClient.getDatasourceApi().getFeatureDBDatasource(workspaceId);
                if (datasource == null) {
                    throw new IllegalStateException("No FeatureDB datasource found for workspace " + workspaceId);
                }
                String address = datasource.getPublicAddress();
                if (!usePublicAddress) {
                    FeatureDBClient featureDBClient = datasource.generateFeatureDBClient(false);
                    try {
                        String privateLinkAddress = featureDBClient.getVpcAddress();
                        address = privateLinkAddress == null ? featureDBClient.getAddress() : privateLinkAddress;
                    } finally {
                        featureDBClient.close();
                    }
                }
                return new LLMConfig(config.getLLMConfigId(), name, config.getModel(), config.getModelType(),
                        config.getBatchSize(),
                        instanceId, address, datasource.getToken(), signature, usePublicAddress);
            }
            Long totalCount = body.getTotalCount();
            if (totalCount == null ? configs.size() < pageSize : (long) page * pageSize >= totalCount) {
                break;
            }
        }
        throw new IllegalArgumentException("LLM configuration not found: " + name);
    }

    public void close() throws Exception {
        if (this.loopData && null != this.scheduledThreadPool) {
            this.scheduledThreadPool.shutdownNow();
        }

        for (Project project : this.projects.values()) {
            project.close();
        }
        this.projects.clear();
        if (loadProjects) {
            HologresFactory.close();
        }
    }
}
