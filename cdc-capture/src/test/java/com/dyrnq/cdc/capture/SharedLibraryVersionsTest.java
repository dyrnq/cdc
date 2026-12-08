package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The libraries that several add-ons share must have one version.
 *
 * <p>The distribution puts the application and all of its add-ons on one classpath, and a
 * classpath holds one class per name: when two jars carry the same class and the bytes differ,
 * the version that wins depends on the order in which the JVM expands the wildcard of the
 * classpath, an order the specification does not fix. The versions of the shared libraries are
 * pinned in the pom of the parent, and this test is the proof that the pinning holds.
 *
 * <p>The test reads the metadata that maven leaves in the jars, so it sees the versions of the
 * classpath and not the bytes of the classes: it is a weak check. The strong one is
 * {@code scripts/check-distribution.py}, which compares the jars of the distribution byte by byte.
 */
class SharedLibraryVersionsTest {

    /**
     * The libraries that several add-ons share, and the version they must all resolve to. The
     * versions are the ones the pom of the parent pins.
     */
    private static final Map<String, String> PINNED = new LinkedHashMap<>();

    static {
        PINNED.put("io.netty:netty-all", "4.1.142.Final");
        PINNED.put("io.netty:netty-common", "4.1.142.Final");
        PINNED.put("com.google.guava:guava", "33.8.0-jre");
        PINNED.put("com.google.code.gson:gson", "2.15.0");
        PINNED.put("at.yawk.lz4:lz4-java", "1.11.4");
        PINNED.put("commons-codec:commons-codec", "1.15");
        PINNED.put("commons-logging:commons-logging", "1.3.5");
        PINNED.put("com.google.errorprone:error_prone_annotations", "2.50.0");
        PINNED.put("com.fasterxml.jackson.core:jackson-core", "2.23.0");
        PINNED.put("com.fasterxml.jackson.core:jackson-annotations", "2.23");
    }

    @Test
    @DisplayName("the libraries that the add-ons share have one version")
    void theSharedLibrariesHaveOneVersion() throws IOException {
        List<String> wrong = new ArrayList<>();
        for (Map.Entry<String, String> library : PINNED.entrySet()) {
            String[] coordinates = library.getKey().split(":");
            Map<String, String> versions = versionsOnTheClasspath(coordinates[0], coordinates[1]);
            assertFalse(versions.isEmpty(), "the library is not on the classpath: " + library.getKey());
            for (Map.Entry<String, String> version : versions.entrySet()) {
                if (!version.getValue().equals(library.getValue())) {
                    wrong.add(library.getKey() + " is in the version " + version.getValue() + " (the pinned one is "
                            + library.getValue() + ") in " + version.getKey());
                }
            }
        }
        assertTrue(wrong.isEmpty(), "the libraries that the add-ons share must have one version: " + wrong);
    }

    /**
     * The versions of a library that are on the classpath, and the jar every one of them comes
     * from. Every jar of the classpath that carries the library has a copy of the metadata of
     * maven, and every one of them is read: the versions that are hidden behind another one are
     * the ones that matter.
     */
    private static Map<String, String> versionsOnTheClasspath(String groupId, String artifactId) throws IOException {
        Map<String, String> versions = new LinkedHashMap<>();
        Enumeration<URL> resources = SharedLibraryVersionsTest.class
                .getClassLoader()
                .getResources("META-INF/maven/" + groupId + "/" + artifactId + "/pom.properties");
        while (resources.hasMoreElements()) {
            URL resource = resources.nextElement();
            if (resource.toString().contains("/org/apache/maven/surefire/")) {
                // the agent of the test harness carries its own copies of the libraries: they are
                // not part of the application, so they do not count
                continue;
            }
            Properties properties = new Properties();
            try (InputStream stream = resource.openStream()) {
                properties.load(stream);
            }
            versions.put(resource.toString(), properties.getProperty("version"));
        }
        return versions;
    }
}
