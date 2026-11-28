package moirai.config;

import moirai.k8s.ClusterView;
import moirai.k8s.IncompleteClusterView;
import moirai.loop.AllocationPolicy;
import moirai.loop.AllocationScheduler;
import moirai.loop.FlinkAdapter;
import moirai.loop.FlinkDeploymentEditor;
import moirai.loop.IncompleteFlinkDeploymentEditor;
import moirai.loop.IncompleteMetricsClient;
import moirai.loop.IncompleteSparkDriverGateway;
import moirai.loop.MetricsClient;
import moirai.loop.SparkAdapter;
import moirai.loop.SparkDriverGateway;
import moirai.submit.AdmissionService;
import moirai.submit.ClusterJobClient;
import moirai.submit.IncompleteClusterJobClient;
import moirai.submit.JobStore;
import moirai.submit.ResourceBuilder;
import moirai.submit.SubmissionService;
import moirai.web.StatusQuery;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class MoiraiConfiguration {

    @Bean
    @ConditionalOnMissingBean
    ClusterView clusterView() {
        return new IncompleteClusterView();
    }

    @Bean
    @ConditionalOnMissingBean
    MetricsClient metricsClient() {
        return new IncompleteMetricsClient();
    }

    @Bean
    @ConditionalOnMissingBean
    SparkDriverGateway sparkDriverGateway() {
        return new IncompleteSparkDriverGateway();
    }

    @Bean
    @ConditionalOnMissingBean
    FlinkDeploymentEditor flinkDeploymentEditor() {
        return new IncompleteFlinkDeploymentEditor();
    }

    @Bean
    @ConditionalOnMissingBean
    ClusterJobClient clusterJobClient() {
        return new IncompleteClusterJobClient();
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    JobStore jobStore() {
        return new JobStore();
    }

    @Bean
    AdmissionService admissionService() {
        return new AdmissionService();
    }

    @Bean
    ResourceBuilder resourceBuilder() {
        return new ResourceBuilder();
    }

    @Bean
    AllocationPolicy allocationPolicy() {
        return new AllocationPolicy();
    }

    @Bean
    SparkAdapter sparkAdapter(SparkDriverGateway drivers, MoiraiProperties properties, Clock clock) {
        return new SparkAdapter(drivers, properties, clock);
    }

    @Bean
    FlinkAdapter flinkAdapter(FlinkDeploymentEditor editor, MoiraiProperties properties) {
        return new FlinkAdapter(editor, properties);
    }

    @Bean
    SubmissionService submissionService(
            AdmissionService admission,
            ResourceBuilder resources,
            ClusterJobClient clusterJobs,
            ClusterView cluster,
            JobStore store,
            MoiraiProperties properties,
            Clock clock) {
        return new SubmissionService(admission, resources, clusterJobs, cluster, store, properties, clock);
    }

    @Bean
    AllocationScheduler allocationScheduler(
            SubmissionService submissions,
            JobStore store,
            ClusterView cluster,
            MetricsClient metrics,
            AllocationPolicy policy,
            SparkAdapter sparkAdapter,
            FlinkAdapter flinkAdapter,
            MoiraiProperties properties,
            Clock clock) {
        return new AllocationScheduler(
                submissions, store, cluster, metrics, policy, sparkAdapter, flinkAdapter, properties, clock);
    }

    @Bean
    StatusQuery statusQuery(ClusterView cluster, JobStore store, MoiraiProperties properties) {
        return new StatusQuery(cluster, store, properties);
    }
}
