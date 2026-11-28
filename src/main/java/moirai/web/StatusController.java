package moirai.web;

import moirai.k8s.ClusterReadException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class StatusController {
    private final StatusQuery statusQuery;

    public StatusController(StatusQuery statusQuery) {
        this.statusQuery = statusQuery;
    }

    @GetMapping("/api/status")
    public ResponseEntity<?> status() {
        try {
            return ResponseEntity.ok(statusQuery.status());
        } catch (ClusterReadException | UnsupportedOperationException ex) {
            return ResponseEntity.status(503).body(new ApiError("quota read failed"));
        }
    }
}
