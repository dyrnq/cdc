package com.dyrnq.cdc.ha.zookeeper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.curator.framework.api.ACLProvider;
import org.apache.zookeeper.data.ACL;

/**
 * The ACL of the nodes that the client of the backend creates.
 *
 * <p>Curator asks the provider for the ACL of a node before it creates it, and also for the ACL
 * of the <b>parents</b> it creates on the way ({@code creatingParentsIfNeeded()}): without a
 * provider the parents would be created open to everyone, and an open parent lets anybody list
 * the nodes below it.
 *
 * <p>The list of the entries is handed over to the client of ZooKeeper as it is: the immutable
 * lists of the JDK cannot be used here, because the client of ZooKeeper 3.9 asks them about a
 * null element (see {@link ZkAcls}).
 */
public class ZkAclProvider implements ACLProvider {

    private final List<ACL> acl;

    public ZkAclProvider(List<ACL> acl) {
        this.acl = acl == null || acl.isEmpty() ? List.of() : Collections.unmodifiableList(new ArrayList<>(acl));
    }

    /**
     * @return the ACL of the nodes
     */
    public List<ACL> acl() {
        return acl;
    }

    @Override
    public List<ACL> getDefaultAcl() {
        return acl;
    }

    @Override
    public List<ACL> getAclForPath(String path) {
        return acl;
    }
}
