package moirai;

import moirai.config.MoiraiProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(MoiraiProperties.class)
public class MoiraiApplication {
    public static void main(String[] args) {
        SpringApplication.run(MoiraiApplication.class, args);
    }
}
