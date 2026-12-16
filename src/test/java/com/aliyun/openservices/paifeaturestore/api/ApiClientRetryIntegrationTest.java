package com.aliyun.openservices.paifeaturestore.api;

import com.aliyun.openservices.paifeaturestore.model.Datasource;
import com.aliyun.paifeaturestore20230621.Client;
import com.aliyun.paifeaturestore20230621.models.GetDatasourceResponse;
import com.aliyun.paifeaturestore20230621.models.GetDatasourceResponseBody;
import com.aliyun.paifeaturestore20230621.models.GetFeatureViewResponse;
import com.aliyun.paifeaturestore20230621.models.GetFeatureViewResponseBody;
import com.aliyun.paifeaturestore20230621.models.GetModelFeatureResponse;
import com.aliyun.paifeaturestore20230621.models.GetModelFeatureResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListDatasourcesRequest;
import com.aliyun.paifeaturestore20230621.models.ListDatasourcesResponse;
import com.aliyun.paifeaturestore20230621.models.ListDatasourcesResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListFeatureEntitiesRequest;
import com.aliyun.paifeaturestore20230621.models.ListFeatureEntitiesResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListFeatureViewsRequest;
import com.aliyun.paifeaturestore20230621.models.ListFeatureViewsResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListInstancesRequest;
import com.aliyun.paifeaturestore20230621.models.ListInstancesResponse;
import com.aliyun.paifeaturestore20230621.models.ListInstancesResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListModelFeaturesRequest;
import com.aliyun.paifeaturestore20230621.models.ListModelFeaturesResponse;
import com.aliyun.paifeaturestore20230621.models.ListModelFeaturesResponseBody;
import com.aliyun.paifeaturestore20230621.models.ListProjectsRequest;
import com.aliyun.paifeaturestore20230621.models.ListProjectsResponse;
import com.aliyun.paifeaturestore20230621.models.ListProjectsResponseBody;
import com.aliyun.tea.TeaException;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongUnaryOperator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ApiClientRetryIntegrationTest {

    private static class StubSdkClient extends Client {
        private final Map<String, AtomicInteger> calls = new HashMap<String, AtomicInteger>();
        private final Set<String> failOnceOps = new HashSet<String>();
        private TeaException failure;

        StubSdkClient(Configuration configuration) throws Exception {
            super(configuration.getConfig());
        }

        void failOnce(String op, int statusCode, String code) {
            failOnceOps.add(op);
            this.failure = teaException(statusCode, code);
        }

        int calls(String op) {
            AtomicInteger count = calls.get(op);
            return count == null ? 0 : count.get();
        }

        private void maybeFail(String op) {
            AtomicInteger count = calls.get(op);
            if (count == null) {
                count = new AtomicInteger();
                calls.put(op, count);
            }
            if (count.incrementAndGet() == 1 && failOnceOps.contains(op)) {
                throw failure;
            }
        }

        @Override
        public ListInstancesResponse listInstances(ListInstancesRequest request) {
            maybeFail("listInstances");
            ListInstancesResponse response = new ListInstancesResponse();
            ListInstancesResponseBody body = new ListInstancesResponseBody();
            ListInstancesResponseBody.ListInstancesResponseBodyInstances instance =
                    new ListInstancesResponseBody.ListInstancesResponseBodyInstances();
            instance.instanceId = "inst-1";
            body.instances = Collections.singletonList(instance);
            response.body = body;
            return response;
        }

        @Override
        public ListProjectsResponse listProjects(String instanceId, ListProjectsRequest request) {
            maybeFail("listProjects");
            ListProjectsResponse response = new ListProjectsResponse();
            ListProjectsResponseBody body = new ListProjectsResponseBody();
            ListProjectsResponseBody.ListProjectsResponseBodyProjects project =
                    new ListProjectsResponseBody.ListProjectsResponseBodyProjects();
            project.projectId = "100001";
            project.name = "test_project";
            project.offlineDatasourceId = "1";
            project.onlineDatasourceId = "2";
            project.offlineDatasourceType = "MaxCompute";
            project.onlineDatasourceType = "FeatureDB";
            body.projects = Collections.singletonList(project);
            response.body = body;
            return response;
        }

        @Override
        public GetDatasourceResponse getDatasource(String instanceId, String datasourceId) {
            maybeFail("getDatasource");
            GetDatasourceResponse response = new GetDatasourceResponse();
            GetDatasourceResponseBody body = new GetDatasourceResponseBody();
            body.name = "ds-" + datasourceId;
            body.datasourceId = datasourceId;
            if ("2".equals(datasourceId)) {
                body.type = "FeatureDB";
                body.config = "{\"fdb_vpc_address\":\"http://vpc\",\"fdb_public_address\":\"http://pub\",\"token\":\"tok\"}";
            } else {
                body.type = "MaxCompute";
                body.uri = "mc_project";
            }
            response.body = body;
            return response;
        }

        @Override
        public ListDatasourcesResponse listDatasources(String instanceId, ListDatasourcesRequest request) {
            maybeFail("listDatasources");
            ListDatasourcesResponse response = new ListDatasourcesResponse();
            ListDatasourcesResponseBody body = new ListDatasourcesResponseBody();
            ListDatasourcesResponseBody.ListDatasourcesResponseBodyDatasources datasource =
                    new ListDatasourcesResponseBody.ListDatasourcesResponseBodyDatasources();
            datasource.datasourceId = "2";
            datasource.name = "ds-2";
            datasource.type = "FeatureDB";
            body.datasources = Collections.singletonList(datasource);
            response.body = body;
            return response;
        }

        @Override
        public com.aliyun.paifeaturestore20230621.models.ListFeatureEntitiesResponse listFeatureEntities(
                String instanceId, ListFeatureEntitiesRequest request) {
            maybeFail("listFeatureEntities");
            com.aliyun.paifeaturestore20230621.models.ListFeatureEntitiesResponse response =
                    new com.aliyun.paifeaturestore20230621.models.ListFeatureEntitiesResponse();
            ListFeatureEntitiesResponseBody body = new ListFeatureEntitiesResponseBody();
            ListFeatureEntitiesResponseBody.ListFeatureEntitiesResponseBodyFeatureEntities entity =
                    new ListFeatureEntitiesResponseBody.ListFeatureEntitiesResponseBodyFeatureEntities();
            entity.featureEntityId = "3";
            entity.name = "user_entity";
            entity.joinId = "user_id";
            entity.projectId = "100001";
            entity.projectName = "test_project";
            body.totalCount = 1;
            body.featureEntities = Collections.singletonList(entity);
            response.body = body;
            return response;
        }

        @Override
        public com.aliyun.paifeaturestore20230621.models.ListFeatureViewsResponse listFeatureViews(
                String instanceId, ListFeatureViewsRequest request) {
            maybeFail("listFeatureViews");
            com.aliyun.paifeaturestore20230621.models.ListFeatureViewsResponse response =
                    new com.aliyun.paifeaturestore20230621.models.ListFeatureViewsResponse();
            ListFeatureViewsResponseBody body = new ListFeatureViewsResponseBody();
            ListFeatureViewsResponseBody.ListFeatureViewsResponseBodyFeatureViews view =
                    new ListFeatureViewsResponseBody.ListFeatureViewsResponseBodyFeatureViews();
            view.featureViewId = "100";
            view.name = "user_fv";
            view.type = "Batch";
            view.featureEntityName = "user_entity";
            view.projectId = "100001";
            view.projectName = "test_project";
            view.writeToFeatureDB = true;
            body.totalCount = 1L;
            body.featureViews = Collections.singletonList(view);
            response.body = body;
            return response;
        }

        @Override
        public GetFeatureViewResponse getFeatureView(String instanceId, String featureViewId) {
            maybeFail("getFeatureView");
            GetFeatureViewResponse response = new GetFeatureViewResponse();
            GetFeatureViewResponseBody body = new GetFeatureViewResponseBody();
            body.projectId = "100001";
            body.projectName = "test_project";
            body.name = "user_fv";
            body.type = "Batch";
            body.config = "{}";
            body.TTL = 86400;
            body.syncOnlineTable = true;
            body.featureEntityId = "3";
            body.featureEntityName = "user_entity";
            body.writeToFeatureDB = true;
            GetFeatureViewResponseBody.GetFeatureViewResponseBodyFields field =
                    new GetFeatureViewResponseBody.GetFeatureViewResponseBodyFields();
            field.name = "user_id";
            field.type = "STRING";
            field.attributes = Collections.singletonList("PrimaryKey");
            body.fields = Collections.singletonList(field);
            response.body = body;
            return response;
        }

        @Override
        public GetModelFeatureResponse getModelFeature(String instanceId, String modelFeatureId) {
            maybeFail("getModelFeature");
            GetModelFeatureResponse response = new GetModelFeatureResponse();
            GetModelFeatureResponseBody body = new GetModelFeatureResponseBody();
            body.name = "model1";
            body.projectId = "100001";
            body.projectName = "test_project";
            GetModelFeatureResponseBody.GetModelFeatureResponseBodyFeatures feature =
                    new GetModelFeatureResponseBody.GetModelFeatureResponseBodyFeatures();
            feature.featureViewName = "user_fv";
            feature.name = "age";
            feature.featureViewId = "100";
            feature.aliasName = "age";
            feature.type = "INT32";
            body.features = Collections.singletonList(feature);
            response.body = body;
            return response;
        }

        @Override
        public ListModelFeaturesResponse listModelFeatures(String instanceId, ListModelFeaturesRequest request) {
            maybeFail("listModelFeatures");
            ListModelFeaturesResponse response = new ListModelFeaturesResponse();
            ListModelFeaturesResponseBody body = new ListModelFeaturesResponseBody();
            ListModelFeaturesResponseBody.ListModelFeaturesResponseBodyModelFeatures modelFeature =
                    new ListModelFeaturesResponseBody.ListModelFeaturesResponseBodyModelFeatures();
            modelFeature.modelFeatureId = "200";
            modelFeature.name = "model1";
            modelFeature.projectId = "100001";
            modelFeature.projectName = "test_project";
            body.totalCount = 1L;
            body.modelFeatures = Collections.singletonList(modelFeature);
            response.body = body;
            return response;
        }
    }

    private static TeaException teaException(int statusCode, String code) {
        TeaException exception = new TeaException();
        exception.setStatusCode(statusCode);
        exception.setCode(code);
        exception.setMessage("simulated error");
        return exception;
    }

    private static OpenApiRetryExecutor noWaitExecutor(final List<Long> delays) {
        return new OpenApiRetryExecutor(3, 500L, 10_000L, new OpenApiRetryExecutor.Sleeper() {
            @Override
            public void sleep(long millis) {
                delays.add(millis);
            }
        }, new LongUnaryOperator() {
            @Override
            public long applyAsLong(long bound) {
                return 0L;
            }
        });
    }

    private static ApiClient newApiClient(final StubSdkClient stub, List<Long> delays) throws Exception {
        Configuration configuration = new Configuration("cn-hangzhou", "test_ak", "test_sk", "test_project");
        ApiClient apiClient = new ApiClient(configuration, noWaitExecutor(delays)) {
            @Override
            public Client getClient() {
                return stub;
            }
        };
        apiClient.setInstanceId("inst-1");
        return apiClient;
    }

    @Test
    public void instanceAndProjectCallsRetryAfter429() throws Exception {
        List<Long> delays = new ArrayList<Long>();
        StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stub.failOnce("listInstances", 429, "Throttling.User");
        stub.failOnce("listProjects", 429, "Throttling.User");
        ApiClient apiClient = newApiClient(stub, delays);

        apiClient.getInstanceApi().getInstance();
        assertEquals("inst-1", apiClient.getInstanceId());
        assertEquals(2, stub.calls("listInstances"));

        ListProjectResponse projects = apiClient.getFsProjectApi().ListProjects();
        assertEquals(1, projects.getProjects().size());
        assertEquals("test_project", projects.getProjects().get(0).getProjectName());
        assertEquals(2, stub.calls("listProjects"));
        assertEquals(2, delays.size());
    }

    @Test
    public void datasourceCallsRetryAfter429() throws Exception {
        List<Long> delays = new ArrayList<Long>();
        StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stub.failOnce("getDatasource", 429, "Throttling.User");
        ApiClient apiClient = newApiClient(stub, delays);

        Datasource datasource = apiClient.getDatasourceApi().getDatasourceById(1);
        assertNotNull(datasource);
        assertEquals("ds-1", datasource.getName());
        assertEquals(2, stub.calls("getDatasource"));
        assertEquals(1, delays.size());
    }

    @Test
    public void featureDBDatasourceRetriesListAndGetIndependently() throws Exception {
        List<Long> delays = new ArrayList<Long>();
        StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stub.failOnce("listDatasources", 429, "Throttling.User");
        stub.failOnce("getDatasource", 429, "Throttling.User");
        ApiClient apiClient = newApiClient(stub, delays);

        Datasource datasource = apiClient.getDatasourceApi().getFeatureDBDatasource("ws-1");
        assertNotNull(datasource);
        assertEquals("ds-2", datasource.getName());
        assertEquals("http://vpc", datasource.getVpcAddress());
        assertEquals(2, stub.calls("listDatasources"));
        assertEquals(2, stub.calls("getDatasource"));
        assertEquals("listDatasources and getDatasource must retry independently",
                2, delays.size());
    }

    @Test
    public void featureEntityCallRetriesAfter429() throws Exception {
        List<Long> delays = new ArrayList<Long>();
        StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stub.failOnce("listFeatureEntities", 429, "Throttling.User");
        ApiClient apiClient = newApiClient(stub, delays);

        ListFeatureEntitiesResponse response =
                apiClient.getFeatureEntityApi().listFeatureEntities("100001", 1, 10);
        assertEquals(Integer.valueOf(1), response.getTotalCount());
        assertEquals(1, response.getFeatureEntities().size());
        assertEquals(2, stub.calls("listFeatureEntities"));
        assertEquals(1, delays.size());
    }

    @Test
    public void featureViewCallsRetryAfter429() throws Exception {
        List<Long> delays = new ArrayList<Long>();
        StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stub.failOnce("listFeatureViews", 429, "Throttling.User");
        ApiClient apiClient = newApiClient(stub, delays);

        ListFeatureViewsResponse response =
                apiClient.getFeatureViewApi().listFeatureViews("100001", 1, 10);
        assertEquals(1, response.getFeatureViews().size());
        assertEquals(2, stub.calls("listFeatureViews"));
        assertEquals(1, delays.size());

        List<Long> delaysByName = new ArrayList<Long>();
        StubSdkClient stubByName = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stubByName.failOnce("listFeatureViews", 429, "Throttling.User");
        ApiClient apiClientByName = newApiClient(stubByName, delaysByName);

        ListFeatureViewsResponse responseByName =
                apiClientByName.getFeatureViewApi().listFeatureViewsByName("user_fv", "100001", 1, 10);
        assertEquals(1, responseByName.getFeatureViews().size());
        assertEquals("user_fv", responseByName.getFeatureViews().get(0).getName());
        assertEquals(2, stubByName.calls("listFeatureViews"));
        assertEquals(1, delaysByName.size());

        List<Long> delaysById = new ArrayList<Long>();
        StubSdkClient stubById = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stubById.failOnce("getFeatureView", 429, "Throttling.User");
        ApiClient apiClientById = newApiClient(stubById, delaysById);

        com.aliyun.openservices.paifeaturestore.model.FeatureView featureView =
                apiClientById.getFeatureViewApi().getFeatureViewById("100");
        assertNotNull(featureView);
        assertEquals("user_fv", featureView.getName());
        assertEquals(2, stubById.calls("getFeatureView"));
        assertEquals(1, delaysById.size());
    }

    @Test
    public void modelCallsRetryAfter429() throws Exception {
        List<Long> delays = new ArrayList<Long>();
        StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stub.failOnce("getModelFeature", 429, "Throttling.User");
        ApiClient apiClient = newApiClient(stub, delays);

        com.aliyun.openservices.paifeaturestore.model.Model model =
                apiClient.getFsModelApi().getModelById("200");
        assertNotNull(model);
        assertEquals("model1", model.getName());
        assertEquals(2, stub.calls("getModelFeature"));
        assertEquals(1, delays.size());

        List<Long> delaysList = new ArrayList<Long>();
        StubSdkClient stubList = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stubList.failOnce("listModelFeatures", 429, "Throttling.User");
        ApiClient apiClientList = newApiClient(stubList, delaysList);

        ListModesResponse listResponse = apiClientList.getFsModelApi().listModels("100001", 1, 10);
        assertEquals(1, listResponse.getModels().size());
        assertEquals(2, stubList.calls("listModelFeatures"));
        assertEquals(1, delaysList.size());

        List<Long> delaysByName = new ArrayList<Long>();
        StubSdkClient stubByName = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
        stubByName.failOnce("listModelFeatures", 429, "Throttling.User");
        ApiClient apiClientByName = newApiClient(stubByName, delaysByName);

        ListModesResponse listResponseByName =
                apiClientByName.getFsModelApi().listModelsByName("model1", "100001", 1, 10);
        assertEquals(1, listResponseByName.getModels().size());
        assertEquals(2, stubByName.calls("listModelFeatures"));
        assertEquals(1, delaysByName.size());
    }

    @Test
    public void deterministicErrorsFailFastWithoutRetry() throws Exception {
        int[] statuses = new int[]{403, 400};
        String[] codes = new String[]{"Forbidden.RAM", "InvalidParameter"};
        for (int i = 0; i < statuses.length; i++) {
            List<Long> delays = new ArrayList<Long>();
            StubSdkClient stub = new StubSdkClient(new Configuration("cn-hangzhou", "ak", "sk", "test_project"));
            stub.failOnce("listInstances", statuses[i], codes[i]);
            ApiClient apiClient = newApiClient(stub, delays);

            try {
                apiClient.getInstanceApi().getInstance();
                fail("Expected fail-fast for status " + statuses[i]);
            } catch (TeaException e) {
                assertEquals(Integer.valueOf(statuses[i]), e.getStatusCode());
                assertEquals(codes[i], e.getCode());
            }
            assertEquals(1, stub.calls("listInstances"));
            assertTrue(delays.isEmpty());
        }
    }
}
