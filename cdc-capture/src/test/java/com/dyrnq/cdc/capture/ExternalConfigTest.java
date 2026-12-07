package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.noear.solon.Solon;
import org.noear.solon.SolonApp;
import com.dyrnq.cdc.capture.boot.TestApp;

/**
 * The priority of the sources of the configuration.
 *
 * <p>The distribution of the release puts the configuration of the operator in a file next to
 * the application ({@code conf/app.yml}), and the launcher of the distribution loads it on top
 * of the configuration of the jar. The arguments of the command line have the priority over
 * that file: the operator can override a value of the file for one run without editing it.
 *
 * <p>The order is the one the javadoc of {@link CaptureApp} announces: the file of the jar, then
 * the external file, then the arguments of the command line.
 */
class ExternalConfigTest {

    @TempDir
    Path dir;

    private SolonApp app;

    @AfterEach
    void stopTheApplication() {
        if (app != null) {
            // Solon.stop() ends the JVM (that is what it is for), which would kill the runner
            // of the tests: the application is stopped without it.
            Solon.stopBlock(false, 1, 0);
            app = null;
        }
        System.clearProperty("cdc.config");
    }

    @Test
    @DisplayName("the arguments of the command line have the priority over the external file")
    void theArgumentsHaveThePriorityOverTheExternalFile() throws IOException {
        Path file = dir.resolve("app.yml");
        Files.writeString(
                file,
                "cdc:\n"
                        + "  capture:\n"
                        + "    mq:\n"
                        + "      type: \"\"\n"
                        + "    mysql:\n"
                        + "      host: 10.9.9.9\n");
        System.setProperty("cdc.config", file.toString());

        app = Solon.start(
                TestApp.class,
                new String[] {"--cdc.capture.mq.type=redis", "--server.port=0"},
                a -> CaptureApp.loadExternalConfig(a));

        assertEquals(
                "redis",
                app.cfg().get("cdc.capture.mq.type"),
                "the arguments of the command line have the priority over the external file");
        assertEquals(
                "10.9.9.9",
                app.cfg().get("cdc.capture.mysql.host"),
                "the external file has the priority over the file of the jar");
    }

    @Test
    @DisplayName("the external file has the priority over the file of the jar")
    void theExternalFileHasThePriorityOverTheFileOfTheJar() throws IOException {
        Path file = dir.resolve("app.yml");
        Files.writeString(file, "cdc:\n" + "  capture:\n" + "    mysql:\n" + "      host: 10.9.9.9\n");
        System.setProperty("cdc.config", file.toString());

        app = Solon.start(TestApp.class, new String[] {"--server.port=0"}, a -> CaptureApp.loadExternalConfig(a));

        assertEquals(
                "10.9.9.9",
                app.cfg().get("cdc.capture.mysql.host"),
                "the external file has the priority over the file of the jar");
    }
}
