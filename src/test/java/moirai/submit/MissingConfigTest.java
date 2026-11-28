package moirai.submit;

import moirai.config.MoiraiProperties;
import moirai.k8s.FakeClusterView;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

class MissingConfigTest {

    @Test
    void missingPodCpuIs503() {
        MoiraiProperties properties = new MoiraiProperties();
        properties.setPodMemoryBytes(1_000L);
        properties.setDefaultReplicas(1);
        JobStore store = new JobStore();
        SubmissionService service = new SubmissionService(
                new AdmissionService(),
                new ResourceBuilder(),
                new RecordingClusterJobClient(),
                new FakeClusterView(),
                store,
                properties,
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        SubmitOutcome outcome = service.submit(new SubmitCommand("spark", "team-a", "1", "job.sql", new byte[] {1}));
        assertThat(outcome.status()).isEqualTo(503);
        assertThat(outcome.error()).contains("moirai.pod-cpu");
        assertThat(store.isEmpty()).isTrue();
    }
}
