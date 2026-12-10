package io.kestra.plugin.soda;

import java.nio.file.Files;
import java.nio.file.Path;

public class UtilsTest {
    // Used with @EnabledIf: no credentials are available on fork/Dependabot CI runs.
    public static boolean hasApplicationDefaultCredentials() {
        String path = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
        return path != null && !path.isBlank() && Files.isRegularFile(Path.of(path));
    }

    // Mirrors the SUFFIX computed in .github/setup-unit.sh: CI runs get their own BigQuery tables so
    // concurrent runs cannot delete each other's data; local runs use the plain name.
    public static String table(String name) {
        String runId = System.getenv("GITHUB_RUN_ID");
        if (runId == null || runId.isEmpty()) {
            return name;
        }
        String attempt = System.getenv("GITHUB_RUN_ATTEMPT");
        return name + "_" + runId + "_" + (attempt == null || attempt.isEmpty() ? "1" : attempt);
    }

    public static String applicationDefaultCredentials() throws Exception {
        return Files.readString(Path.of(System.getenv("GOOGLE_APPLICATION_CREDENTIALS")));
    }
}
