package com.dyrnq.cdc.ha.zookeeper;

/**
 * The ensemble did not enforce the ACL of the nodes of the backend.
 *
 * <p>It is a configuration error and not a transient failure: the ensemble could not bind the
 * nodes to the identity of the client, either because the client did not authenticate or because
 * the ACL does not match the identity it proved. The backend refuses to work in that case: it
 * would be a lie to pretend that the nodes are protected.
 */
public class ZkAclException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    public ZkAclException(String message) {
        super(message);
    }

    public ZkAclException(String message, Throwable cause) {
        super(message, cause);
    }
}
