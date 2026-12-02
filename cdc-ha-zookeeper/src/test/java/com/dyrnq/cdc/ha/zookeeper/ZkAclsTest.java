package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of {@link ZkAcls}, the ACL of the nodes of the ZooKeeper backend.
 *
 * <p>They do not need an ensemble.
 */
class ZkAclsTest {

    private static ZkOptions options(String... keyValues) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return ZkOptions.from(SpiOptions.of(map));
    }

    @Test
    @DisplayName("without a credential the nodes are open to everyone")
    void openWithoutCredential() {
        List<ACL> acl = ZkAcls.of(options("connect", "127.0.0.1:2181"));
        assertEquals(ZooDefs.Ids.OPEN_ACL_UNSAFE, acl);
    }

    @Test
    @DisplayName("the ACL of a credential is bound to the identity of the client")
    void derivedFromTheCredential() {
        List<ACL> acl = ZkAcls.of(options("username", "cdc", "auth", "secret"));
        assertEquals(1, acl.size());
        ACL entry = acl.get(0);
        assertEquals("auth", entry.getId().getScheme());
        assertEquals("cdc", entry.getId().getId());
        assertEquals(ZooDefs.Perms.ALL, entry.getPerms());
    }

    @Test
    @DisplayName("the list of the ACL survives the check of the client of ZooKeeper")
    void theListToleratesNull() {
        // the client of ZooKeeper 3.9 asks the list of the ACL about a null element, and the
        // immutable lists of the JDK throw a NullPointerException when they are asked about one
        List<ACL> acl = ZkAcls.of(options("username", "cdc", "auth", "secret"));
        assertDoesNotThrow(() -> acl.contains(null));
        assertDoesNotThrow(() -> ZkAcls.parse("auth:cdc:cdrwa").contains(null));
    }

    @Test
    @DisplayName("the configured ACL wins over the credential")
    void theConfiguredAclWins() {
        List<ACL> acl = ZkAcls.of(options("username", "cdc", "auth", "secret", "acl", "auth:cdc:r"));
        assertEquals(1, acl.size());
        assertEquals("auth", acl.get(0).getId().getScheme());
        assertEquals(ZooDefs.Perms.READ, acl.get(0).getPerms());
    }

    @Test
    @DisplayName("an entry is a scheme, an identity and the permissions")
    void parsesAnEntry() {
        List<ACL> acl = ZkAcls.parse("auth:cdc:cdrwa");
        assertEquals(1, acl.size());
        assertEquals("auth", acl.get(0).getId().getScheme());
        assertEquals("cdc", acl.get(0).getId().getId());
        assertEquals(ZooDefs.Perms.ALL, acl.get(0).getPerms());
    }

    @Test
    @DisplayName("the permissions can be listed one by one")
    void parsesThePermissions() {
        List<ACL> acl = ZkAcls.parse("auth:cdc:c,d,r,w,a");
        assertEquals(ZooDefs.Perms.ALL, acl.get(0).getPerms());
        assertEquals(ZooDefs.Perms.READ, ZkAcls.parse("auth:cdc:r").get(0).getPerms());
        assertEquals(ZooDefs.Perms.CREATE, ZkAcls.parse("auth:cdc:c").get(0).getPerms());
        assertEquals(
                ZooDefs.Perms.DELETE | ZooDefs.Perms.WRITE,
                ZkAcls.parse("auth:cdc:dw").get(0).getPerms());
    }

    @Test
    @DisplayName("several entries are separated by a semicolon")
    void parsesSeveralEntries() {
        List<ACL> acl = ZkAcls.parse("auth:cdc:cdrwa;world:anyone:r");
        assertEquals(2, acl.size());
        assertEquals("auth", acl.get(0).getId().getScheme());
        assertEquals("world", acl.get(1).getId().getScheme());
        assertEquals("anyone", acl.get(1).getId().getId());
    }

    @Test
    @DisplayName("the auth scheme accepts an empty identity")
    void parsesTheEmptyIdentity() {
        List<ACL> acl = ZkAcls.parse("auth::cdrwa");
        assertEquals(1, acl.size());
        assertEquals("auth", acl.get(0).getId().getScheme());
        assertEquals("", acl.get(0).getId().getId());
    }

    @Test
    @DisplayName("the other schemes need an identity")
    void rejectsAnEmptyIdentity() {
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse("digest::cdrwa"));
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse("world::cdrwa"));
    }

    @Test
    @DisplayName("an entry that is not a scheme, an identity and the permissions is rejected")
    void rejectsBrokenEntries() {
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse("auth:cdc"));
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse("auth"));
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse(":cdc:cdrwa"));
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse(""));
    }

    @Test
    @DisplayName("a permission that does not exist is rejected")
    void rejectsAnUnknownPermission() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse("auth:cdc:x"));
        assertTrue(e.getMessage().contains("'x'"), "the message does not name the permission: " + e.getMessage());
    }

    @Test
    @DisplayName("the permissions of an entry that grants nothing are rejected")
    void rejectsEmptyPermissions() {
        assertThrows(IllegalArgumentException.class, () -> ZkAcls.parse("auth:cdc:"));
    }
}
