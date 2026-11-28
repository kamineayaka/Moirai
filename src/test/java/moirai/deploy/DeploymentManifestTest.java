package moirai.deploy;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class DeploymentManifestTest {

    @Test
    void deploymentHasOneReplica() throws Exception {
        String yaml = Files.readString(Path.of("deploy/deployment.yaml"));
        assertThat(yaml).contains("replicas: 1");
        assertThat(yaml).doesNotContain("replicas: 2");
    }
}
