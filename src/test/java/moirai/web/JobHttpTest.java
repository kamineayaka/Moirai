package moirai.web;

import moirai.k8s.FakeClusterView;
import moirai.model.TenantQuota;
import moirai.submit.JobStore;
import moirai.submit.RecordingClusterJobClient;
import moirai.submit.SparkJobSpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Import(JobHttpTest.Fakes.class)
@TestPropertySource(properties = {
        "spring.task.scheduling.enabled=false",
        "spring.main.allow-bean-definition-overriding=true",
        "moirai.pod-cpu=1",
        "moirai.pod-memory-bytes=1000",
        "moirai.default-replicas=2",
        "moirai.flink-lag-threshold=100",
        "moirai.flink-scale-down-lag-threshold=10"
})
class JobHttpTest {
    @Autowired MockMvc mvc;
    @Autowired FakeClusterView cluster;
    @Autowired JobStore store;
    @Autowired RecordingClusterJobClient jobs;

    @BeforeEach
    void reset() {
        store.replaceAll(java.util.List.of());
        cluster.fail = false;
        cluster.requestFits = true;
        cluster.defaultScaleFits = true;
        cluster.namespaces.clear();
        cluster.namespaces.add("team-a");
        cluster.quotas.clear();
        cluster.quotas.put("team-a", new TenantQuota("team-a", 10, 1_000_000));
        jobs.created.clear();
        jobs.fail = false;
    }

    @Test
    void rootPageShowsSubmitFormAndResourceTerms() throws Exception {
        String html = mvc.perform(get("/")).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertThat(html).contains("name=\"engine\"", "name=\"tenant\"", "name=\"weight\"", "name=\"script\"");
        assertThat(html).contains("multipart/form-data", "spark", "flink");
        assertThat(html).contains("quota", "fair share", "request", "allocation", "limit", "usage", "overcommit");
        assertThat(html).doesNotContain("name=\"request\"", "name=\"limit\"", "name=\"allocation\"");
        assertThat(html.toLowerCase()).doesNotContain(".yaml");
    }

    @Test
    void statusReturnsQuotaQAndJobs() throws Exception {
        submit("spark", "team-a", "1", "select 1");
        mvc.perform(get("/api/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenants[0].name").value("team-a"))
                .andExpect(jsonPath("$.tenants[0].quotaCpu").value(10.0))
                .andExpect(jsonPath("$.tenants[0].Qcpu").value(10.0))
                .andExpect(jsonPath("$.tenants[0].Qmemory").value(1_000_000))
                .andExpect(jsonPath("$.jobs[0].engine").value("spark"))
                .andExpect(jsonPath("$.jobs[0].requestReplicas").value(1))
                .andExpect(jsonPath("$.jobs[0].allocationReplicas").value(2))
                .andExpect(jsonPath("$.jobs[0].phase").value("running"))
                .andExpect(jsonPath("$.jobs[0].queuePosition").doesNotExist());
    }

    @Test
    void postRunningReturns202() throws Exception {
        mvc.perform(submitRequest("spark", "team-a", "1", "select 1"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.phase").value("running"))
                .andExpect(jsonPath("$.initialReplicas").value(2))
                .andExpect(jsonPath("$.limitReplicas").value(10))
                .andExpect(jsonPath("$.queuePosition").doesNotExist());
        assertThat(jobs.created).hasSize(1);
        assertThat(((SparkJobSpec) jobs.created.get(0)).executorInstances()).isEqualTo(2);
    }

    @Test
    void postQueuedReturns202WithQueuePosition() throws Exception {
        cluster.requestFits = false;
        mvc.perform(submitRequest("flink", "team-a", "1", "jar"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.phase").value("queued"))
                .andExpect(jsonPath("$.queuePosition").value(1))
                .andExpect(jsonPath("$.initialReplicas").value(org.hamcrest.Matchers.nullValue()));
        assertThat(jobs.created).isEmpty();
        assertThat(store.queued()).hasSize(1);
    }

    @Test
    void rejectsWeightBelowOne() throws Exception {
        mvc.perform(submitRequest("spark", "team-a", "0.5", "select 1")).andExpect(status().isBadRequest());
        assertThat(store.isEmpty()).isTrue();
    }

    @Test
    void acceptsFractionalWeightAtLeastOne() throws Exception {
        mvc.perform(submitRequest("spark", "team-a", "1.5", "select 1")).andExpect(status().isAccepted());
        assertThat(store.all().get(0).weight()).isEqualTo(1.5);
    }

    @Test
    void missingWeightDefaultsToOne() throws Exception {
        mvc.perform(multipart("/api/jobs")
                        .file(script("select 1"))
                        .param("engine", "spark")
                        .param("tenant", "team-a"))
                .andExpect(status().isAccepted());
        assertThat(store.all().get(0).weight()).isEqualTo(1);
    }

    @Test
    void rejectsEmptyScript() throws Exception {
        mvc.perform(multipart("/api/jobs")
                        .file(new MockMultipartFile("script", "job.sql", "text/plain", new byte[0]))
                        .param("engine", "spark")
                        .param("tenant", "team-a")
                        .param("weight", "1"))
                .andExpect(status().isBadRequest());
        assertThat(store.isEmpty()).isTrue();
    }

    @Test
    void rejectsUnknownEngine() throws Exception {
        mvc.perform(submitRequest("yarn", "team-a", "1", "select 1")).andExpect(status().isBadRequest());
        assertThat(store.isEmpty()).isTrue();
    }

    @Test
    void rejectsTenantWithoutQuota() throws Exception {
        cluster.namespaces.add("bare");
        mvc.perform(submitRequest("spark", "missing", "1", "select 1")).andExpect(status().isBadRequest());
        mvc.perform(submitRequest("spark", "bare", "1", "select 1")).andExpect(status().isBadRequest());
        assertThat(store.isEmpty()).isTrue();
    }

    @Test
    void quotaReadFailureIs503AndStoresNothing() throws Exception {
        cluster.fail = true;
        mvc.perform(submitRequest("spark", "team-a", "1", "select 1"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("quota read failed"));
        assertThat(store.isEmpty()).isTrue();
    }

    @Test
    void incompleteApplyDoesNotStoreTheJob() throws Exception {
        jobs.fail = true;
        mvc.perform(submitRequest("spark", "team-a", "1", "select 1"))
                .andExpect(status().isInternalServerError());
        assertThat(store.isEmpty()).isTrue();
    }

    private void submit(String engine, String tenant, String weight, String body) throws Exception {
        mvc.perform(submitRequest(engine, tenant, weight, body)).andExpect(status().isAccepted());
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder submitRequest(
            String engine, String tenant, String weight, String body) {
        return multipart("/api/jobs")
                .file(script(body))
                .param("engine", engine)
                .param("tenant", tenant)
                .param("weight", weight);
    }

    private static MockMultipartFile script(String body) {
        return new MockMultipartFile("script", "job.sql", "text/plain", body.getBytes(StandardCharsets.UTF_8));
    }

    @TestConfiguration
    static class Fakes {
        @Bean
        @Primary
        FakeClusterView clusterView() {
            return new FakeClusterView();
        }

        @Bean
        @Primary
        RecordingClusterJobClient clusterJobClient() {
            return new RecordingClusterJobClient();
        }
    }
}
