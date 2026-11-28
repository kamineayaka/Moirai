package moirai.web;

import moirai.submit.SubmissionService;
import moirai.submit.SubmitCommand;
import moirai.submit.SubmitOutcome;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

@RestController
public class SubmissionController {
    private final SubmissionService submissions;

    public SubmissionController(SubmissionService submissions) {
        this.submissions = submissions;
    }

    @PostMapping(value = "/api/jobs", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<?> submit(
            @RequestParam(value = "engine", required = false) String engine,
            @RequestParam(value = "tenant", required = false) String tenant,
            @RequestParam(value = "weight", required = false) String weight,
            @RequestParam(value = "script", required = false) MultipartFile script) {
        byte[] bytes = new byte[0];
        String fileName = null;
        if (script != null && !script.isEmpty()) {
            try {
                bytes = script.getBytes();
                fileName = script.getOriginalFilename();
            } catch (java.io.IOException ex) {
                return ResponseEntity.badRequest().body(new ApiError("script is empty"));
            }
        }
        SubmitOutcome outcome = submissions.submit(new SubmitCommand(engine, tenant, weight, fileName, bytes));
        if (outcome.accepted() != null) {
            SubmitOutcome.Accepted accepted = outcome.accepted();
            return ResponseEntity.status(outcome.status()).body(new SubmitResponse(
                    accepted.jobId(),
                    accepted.phase(),
                    accepted.initialReplicas(),
                    accepted.limitReplicas(),
                    accepted.queuePosition()));
        }
        return ResponseEntity.status(outcome.status()).body(new ApiError(outcome.error()));
    }
}
