package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.noear.solon.core.Props;

/**
 * The rules that decide whether the HA mode is on.
 *
 * <p>The election backend is the switch: configuring one means "the replicas of this job elect one
 * leader among them". The flag can still force the mode on or off.
 */
class HaModeTest {

    @Test
    @DisplayName("without any configuration the capture runs standalone")
    void standaloneByDefault() {
        CaptureConfig config = new CaptureConfig();
        assertFalse(config.ha.haEnabled());
        // the fallback of the HA mode, it is only used when the mode is on
        assertEquals("jdbc", config.ha.effectiveElector());
    }

    @Test
    @DisplayName("a configured election enables the HA mode")
    void theElectionEnablesTheMode() {
        CaptureConfig config = new CaptureConfig();
        config.ha.elector = "zookeeper";
        assertTrue(config.ha.haEnabled());
        assertEquals("zookeeper", config.ha.effectiveElector());
    }

    @Test
    @DisplayName("a blank election is no election")
    void aBlankElectionIsNoElection() {
        CaptureConfig config = new CaptureConfig();
        config.ha.elector = "   ";
        assertFalse(config.ha.haEnabled());
    }

    @Test
    @DisplayName("an explicit true forces the mode on with the advisory lock of the source MySQL")
    void anExplicitTrueForcesTheModeOn() {
        CaptureConfig config = new CaptureConfig();
        config.ha.enabled = Boolean.TRUE;
        assertTrue(config.ha.haEnabled());
        assertEquals("jdbc", config.ha.effectiveElector());
    }

    @Test
    @DisplayName("an explicit false wins over a configured election")
    void anExplicitFalseWins() {
        CaptureConfig config = new CaptureConfig();
        config.ha.elector = "zookeeper";
        config.ha.enabled = Boolean.FALSE;
        assertFalse(config.ha.haEnabled());
    }

    @Test
    @DisplayName("an explicit true wins over an empty election")
    void anExplicitTrueWithAnEmptyElection() {
        CaptureConfig config = new CaptureConfig();
        config.ha.enabled = Boolean.TRUE;
        assertTrue(config.ha.haEnabled());
    }

    @Test
    @DisplayName("an absent flag stays absent, so the mode can be derived from the election")
    void anAbsentFlagStaysAbsent() {
        CaptureConfig.Ha ha = bindHa("cdc.capture.ha.elector=zookeeper");
        assertNull(ha.enabled);
        assertTrue(ha.haEnabled());
    }

    @Test
    @DisplayName("the flag of the configuration is bound to the tri-state")
    void theFlagIsBound() {
        assertEquals(Boolean.FALSE, bindHa("cdc.capture.ha.enabled=false").enabled);
        assertEquals(Boolean.TRUE, bindHa("cdc.capture.ha.enabled=true").enabled);
    }

    /**
     * Binds a configuration the way Solon does: the properties of the prefix are bound to the
     * configuration bean.
     *
     * @param keyValues the properties, as "key=value"
     * @return the bound configuration
     */
    private static CaptureConfig.Ha bindHa(String... keyValues) {
        Props props = new Props();
        for (String keyValue : keyValues) {
            int i = keyValue.indexOf('=');
            props.setProperty(keyValue.substring(0, i), keyValue.substring(i + 1));
        }
        CaptureConfig.Ha ha = new CaptureConfig.Ha();
        props.getProp("cdc.capture.ha").bindTo(ha);
        return ha;
    }
}
