package moirai.submit;

public record SubmitCommand(String engine, String tenant, String weight, String scriptFileName, byte[] script) {
}
