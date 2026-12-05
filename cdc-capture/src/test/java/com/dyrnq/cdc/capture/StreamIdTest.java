package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.capture.offset.MemoryOffsetStoreProvider;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.mysql.MySqlSourceConfig;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreFactory;

/**
 * The identity of the stream.
 *
 * <p>The address of the source is a bad identity: it changes when the source moves (another host,
 * another port, another name for the same database), and it is the same for two tasks of one
 * source. The capture therefore asks for the offset under the identity of the stream
 * ({@code cdc.capture.stream-id}), and the operator declares what a missing offset means
 * ({@code cdc.capture.offset-missing-policy}).
 */
class StreamIdTest {

    @BeforeEach
    void clearTheStorage() {
        MemoryOffsetStoreProvider.clear();
    }

    /**
     * @param host the address of the source
     * @param port the port of the source
     * @return the source configuration
     */
    private static MySqlSourceConfig source(String host, int port) {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setHost(host);
        config.setPort(port);
        return config;
    }

    /**
     * Creates the shared storage of a stream, the way the capture does.
     *
     * @param streamId     the identity of the stream
     * @param sourceConfig the source configuration
     * @return the storage
     */
    private static OffsetStore store(String streamId, MySqlSourceConfig sourceConfig) {
        OffsetStoreContext context =
                CaptureService.newOffsetStoreContext(streamId, sourceConfig, SpiOptions.of(Map.of()));
        return OffsetStoreFactory.create(MemoryOffsetStoreProvider.TYPE, context);
    }

    @Test
    @DisplayName("the identity of the stream is the address of the source by default")
    void theIdentityIsTheAddressOfTheSourceByDefault() {
        MySqlSourceConfig source = source("10.0.0.9", 3306);

        assertEquals("10.0.0.9:3306", CaptureService.resolveStreamId(source, ""));
        assertEquals("10.0.0.9:3306", CaptureService.resolveStreamId(source, null));
        assertEquals("10.0.0.9:3306", CaptureService.resolveStreamId(source, "   "));
    }

    @Test
    @DisplayName("the configured identity wins over the address of the source")
    void theConfiguredIdentityWins() {
        MySqlSourceConfig source = source("10.0.0.9", 3306);

        assertEquals("orders", CaptureService.resolveStreamId(source, "orders"));
        assertEquals("orders", CaptureService.resolveStreamId(source, "  orders  "));
    }

    @Test
    @DisplayName("the identity of a stream does not change when the source moves")
    void theIdentityDoesNotChangeWhenTheSourceMoves() {
        String before = CaptureService.resolveStreamId(source("10.0.0.9", 3306), "orders");
        String after = CaptureService.resolveStreamId(source("10.0.0.10", 3307), "orders");

        assertEquals(before, after, "the stream is the same one, the address of the source is not");
        assertNotEquals(
                CaptureService.resolveStreamId(source("10.0.0.9", 3306), ""),
                CaptureService.resolveStreamId(source("10.0.0.10", 3307), ""),
                "without a configured identity the address decides, and the offset is lost");
    }

    @Test
    @DisplayName("the offset storage is asked under the identity of the stream")
    void theStorageIsAskedUnderTheIdentityOfTheStream() {
        OffsetStoreContext context =
                CaptureService.newOffsetStoreContext("orders", source("10.0.0.10", 3307), SpiOptions.of(Map.of()));

        assertEquals("orders", context.sourceId(), "the storage is keyed by the identity of the stream");
    }

    @Test
    @DisplayName("the offset of a stream that moved is found under its identity")
    void theOffsetOfAStreamThatMovedIsFound() {
        OffsetStore before = store("orders", source("10.0.0.9", 3306));
        before.save(new BinlogOffset("mysql-bin.000004", 1234L, "", 0L));

        // the source moves to another host, the stream keeps its identity
        OffsetStore after = store("orders", source("10.0.0.10", 3307));
        BinlogOffset found = after.load();

        assertNotNull(
                found,
                "the offset of the stream was not found: the capture would start at the current position"
                        + " of the source and the increments of the window would be lost");
        assertEquals("mysql-bin.000004", found.getFile());
        assertEquals(1234L, found.getPosition());
    }

    @Test
    @DisplayName("another identity does not find the offset of the stream")
    void anotherIdentityDoesNotFindTheOffset() {
        OffsetStore orders = store("orders", source("10.0.0.9", 3306));
        orders.save(new BinlogOffset("mysql-bin.000004", 1234L, "", 0L));

        OffsetStore inventory = store("inventory", source("10.0.0.9", 3306));

        assertNull(inventory.load(), "the offset of another stream was found");
        assertNull(MemoryOffsetStoreProvider.offsetOf("inventory"));
    }

    @Test
    @DisplayName("the lock belongs to the stream, and not to the address of the source")
    void theLockBelongsToTheStream() {
        assertEquals("cdc-capture:orders", CaptureService.resolveLockName(null, "orders"));
        assertEquals("cdc-capture:orders", CaptureService.resolveLockName("  ", "orders"));
        assertEquals("my-own-lock", CaptureService.resolveLockName("my-own-lock", "orders"));
        assertEquals(
                CaptureService.resolveLockName(null, "orders"),
                CaptureService.resolveLockName(null, "orders"),
                "the lock of a stream does not depend on the address of the source");
    }

    @Test
    @DisplayName("the capture refuses to start when the offset of the stream is missing")
    void theCaptureRefusesToStartWhenTheOffsetIsMissing() {
        OffsetStore store = store("orders", source("10.0.0.9", 3306));

        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> CaptureService.checkTheOffsetIsThere(store, CaptureConfig.OffsetMissingPolicy.FAIL, "orders"));

        assertTrue(e.getMessage().contains("orders"), e.getMessage());
        assertTrue(e.getMessage().contains("offset-missing-policy"), e.getMessage());
    }

    @Test
    @DisplayName("the capture starts at the current position when the policy says so")
    void theCaptureStartsWhenThePolicySaysSo() {
        OffsetStore store = store("orders", source("10.0.0.9", 3306));

        assertDoesNotThrow(
                () -> CaptureService.checkTheOffsetIsThere(store, CaptureConfig.OffsetMissingPolicy.LATEST, "orders"));
    }

    @Test
    @DisplayName("a capture without a storage has no missing offset")
    void aCaptureWithoutAStorageHasNoMissingOffset() {
        assertDoesNotThrow(
                () -> CaptureService.checkTheOffsetIsThere(null, CaptureConfig.OffsetMissingPolicy.FAIL, "orders"));
    }

    @Test
    @DisplayName("the policy of a missing offset is parsed")
    void thePolicyOfAMissingOffsetIsParsed() {
        assertEquals(CaptureConfig.OffsetMissingPolicy.FAIL, CaptureConfig.OffsetMissingPolicy.parse("fail"));
        assertEquals(CaptureConfig.OffsetMissingPolicy.FAIL, CaptureConfig.OffsetMissingPolicy.parse("FAIL"));
        assertEquals(CaptureConfig.OffsetMissingPolicy.LATEST, CaptureConfig.OffsetMissingPolicy.parse("latest"));
        assertEquals(CaptureConfig.OffsetMissingPolicy.LATEST, CaptureConfig.OffsetMissingPolicy.parse(""));
        assertEquals(CaptureConfig.OffsetMissingPolicy.LATEST, CaptureConfig.OffsetMissingPolicy.parse(null));
        // an unknown policy is the first start of a capture: it must not break the capture
        assertEquals(CaptureConfig.OffsetMissingPolicy.LATEST, CaptureConfig.OffsetMissingPolicy.parse("nope"));
    }

    @Test
    @DisplayName("the default policy of a missing offset is 'latest'")
    void theDefaultPolicyIsLatest() {
        CaptureConfig config = new CaptureConfig();

        assertEquals("latest", config.offsetMissingPolicy);
        assertEquals(CaptureConfig.OffsetMissingPolicy.LATEST, config.effectiveOffsetMissingPolicy());
    }
}
