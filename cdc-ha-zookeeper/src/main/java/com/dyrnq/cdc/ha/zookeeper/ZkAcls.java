package com.dyrnq.cdc.ha.zookeeper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Id;

/**
 * The ACL of the nodes of the ZooKeeper backend.
 *
 * <p><b>Why the nodes have to be protected</b>: the offset of a source and the election of the
 * capture live in the ensemble. An ensemble without an ACL lets anybody read the offset (the
 * position of the source in its binlog), write it (a leader that is not the leader anymore can
 * move the offset of the job backwards) and take part in the election (a candidate that is not a
 * replica of the capture can win the leadership and stop the capture of the real replicas).
 *
 * <p><b>The identity of the client</b>: the digest authentication proves a credential
 * ({@code user:password}) to the server, which turns it into the identity
 * {@code digest:user:base64(sha1(user:password))}. The provider of the digest scheme is built into
 * ZooKeeper since 3.5 and it is enabled by default; an older ensemble needs
 *
 * <pre>{@code
 * authProvider.1=org.apache.zookeeper.server.auth.DigestAuthenticationProvider
 * }</pre>
 *
 * <p>in its {@code zoo.cfg}.
 *
 * <p><b>The "auth" identity</b>: the ACL of the nodes of the backend does not name the digest
 * identity but the {@code auth} one, which the server expands into the identities that the client
 * proved when it creates the node. The node therefore belongs to the user of the credential,
 * whichever scheme proved it, and the client does not have to know how the server hashes it.
 *
 * <p>The expansion is also what makes the protection real: the server <b>refuses</b> to create a
 * node with an {@code auth} identity when the client did not authenticate
 * ({@code InvalidACLException}). A backend that pretends to be protected while the ensemble ignores
 * the identity is worse than an unprotected one, so the backend refuses to work in that case
 * instead of creating a node that anybody can read.
 *
 * <p><b>The format of the ACL</b>: the entries are separated by {@code ;}, and an entry is
 * {@code scheme:id:permissions}, e.g. {@code auth:cdc:cdrwa;world:anyone:r}. The permissions are
 * the letters {@code c} (create), {@code d} (delete), {@code r} (read), {@code w} (write) and
 * {@code a} (admin), separated by commas or concatenated. The identity of the {@code auth} scheme
 * may be empty ({@code auth::cdrwa}), which binds the node to any authenticated client. The
 * identity of the digest scheme is the <b>hash</b> of the credential, not the credential itself:
 * the server stores the ACL as it was sent.
 */
public final class ZkAcls {

    private static final Logger LOG = Logger.getLogger(ZkAcls.class.getName());

    /**
     * The message that tells the operator what the ensemble is missing.
     */
    private static final String AUTH_HINT = "The client has to be authenticated to own the nodes: check the options "
            + "'username' and 'auth' of the backend, and that the ensemble knows the authentication provider of the "
            + "digest scheme (it is built in and enabled by default since ZooKeeper 3.5, an older ensemble needs "
            + "'authProvider.1=org.apache.zookeeper.server.auth.DigestAuthenticationProvider' in its zoo.cfg)";

    /**
     * The scheme that the server expands into the identities that the client proved.
     */
    private static final String AUTH_SCHEME = "auth";

    /**
     * The nodes that were already reported as too permissive, so that the warning is logged once
     * per node and not on every attempt.
     */
    private static final Set<String> REPORTED = ConcurrentHashMap.newKeySet();

    private ZkAcls() {}

    /**
     * The ACL of the nodes of the backend.
     *
     * @param options the options of the backend
     * @return the ACL; never empty
     * @throws IllegalArgumentException when the configured ACL cannot be parsed
     */
    public static List<ACL> of(ZkOptions options) {
        if (options.acl() != null && !options.acl().isEmpty()) {
            return parse(options.acl());
        }
        if (options.credential() != null) {
            // The "auth" identity is bound by the server to the identities that the client proved:
            // the node belongs to the user of the credential. The server refuses to create it when
            // the client is not authenticated, so the node is never left open to everyone.
            return listOf(List.of(new ACL(ZooDefs.Perms.ALL, new Id(AUTH_SCHEME, options.username()))));
        }
        return ZooDefs.Ids.OPEN_ACL_UNSAFE;
    }

    /**
     * Parses an ACL.
     *
     * @param spec the entries, separated by {@code ;}, e.g. {@code auth:cdc:cdrwa}
     * @return the ACL
     * @throws IllegalArgumentException when an entry cannot be parsed
     */
    public static List<ACL> parse(String spec) {
        List<ACL> acl = new ArrayList<>();
        for (String entry : spec.split(";")) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int first = trimmed.indexOf(':');
            int last = trimmed.lastIndexOf(':');
            if (first <= 0 || last <= first || last == trimmed.length() - 1) {
                throw new IllegalArgumentException("The ACL '" + trimmed + "' is not in the form "
                        + "scheme:id:permissions (e.g. auth:cdc:cdrwa)");
            }
            String scheme = trimmed.substring(0, first).trim();
            String id = trimmed.substring(first + 1, last).trim();
            String permissions = trimmed.substring(last + 1).trim();
            if (scheme.isEmpty()) {
                throw new IllegalArgumentException("The ACL '" + trimmed + "' has no scheme");
            }
            if (id.isEmpty() && !AUTH_SCHEME.equals(scheme)) {
                // only the "auth" scheme has an identity that may be empty: it is bound to any
                // authenticated client
                throw new IllegalArgumentException(
                        "The ACL '" + trimmed + "' has no identity (only the 'auth' scheme " + "accepts an empty one)");
            }
            acl.add(new ACL(permissions(permissions), new Id(scheme, id)));
        }
        if (acl.isEmpty()) {
            throw new IllegalArgumentException("The ACL '" + spec + "' does not hold a single entry");
        }
        return listOf(acl);
    }

    /**
     * Checks that the ensemble applied the ACL that was asked for.
     *
     * <p>The check runs right after a node was created: it is the only moment where the backend
     * can tell that the identity of the client was accepted by the ensemble. When the ensemble
     * dropped it, the node is not protected at all, and the backend refuses to go on.
     *
     * @param client   the client
     * @param path     the path of the node
     * @param expected the ACL that was asked for
     * @throws ZkAclException when the ensemble did not apply the ACL
     */
    public static void verify(CuratorFramework client, String path, List<ACL> expected) {
        List<ACL> stored = read(client, path, true);
        for (ACL want : expected) {
            if (stored.stream().noneMatch(got -> same(want, got))) {
                throw new ZkAclException("The ensemble did not apply the ACL of " + path + ": the entry "
                        + describe(want) + " is missing from the ACL that is stored (" + describeAll(stored)
                        + "). " + AUTH_HINT);
            }
        }
    }

    /**
     * Warns when a node is more permissive than the ACL of the backend.
     *
     * <p>The nodes that were created before the backend was protected keep the ACL they were
     * created with: they have to be deleted to be protected. The warning says so, instead of
     * leaving the operator with the impression that everything is protected.
     *
     * @param client   the client
     * @param path     the path of the node
     * @param expected the ACL of the backend
     */
    public static void checkPermissive(CuratorFramework client, String path, List<ACL> expected) {
        if (!REPORTED.add(path)) {
            // the node was already reported
            return;
        }
        List<ACL> stored;
        try {
            stored = read(client, path, false);
        } catch (RuntimeException e) {
            LOG.warning("Failed to read the ACL of " + path + ": " + e.getMessage());
            return;
        }
        for (ACL got : stored) {
            ACL match = match(expected, got);
            if (match == null) {
                LOG.warning("The node " + path + " does not have the ACL of the backend: it holds the entry "
                        + describe(got) + ", which does not grant the access of " + describeAll(expected)
                        + ". Delete the node to have it created again with the ACL of the backend");
            } else if ((got.getPerms() & ~match.getPerms()) != 0) {
                LOG.warning("The node " + path + " is more permissive than the ACL of the backend: it holds the entry "
                        + describe(got) + ", which grants more permissions than " + describe(match)
                        + ". Delete the node to have it created again with the ACL of the backend");
            }
        }
    }

    /**
     * Warns when one of the parents of a node is more permissive than the ACL of the backend.
     *
     * <p>The parents are the entry point of the tree: an open parent lets anybody list the nodes
     * below it, even when the nodes themselves are protected.
     *
     * @param client   the client
     * @param path     the path of the node
     * @param expected the ACL of the backend
     */
    public static void checkParents(CuratorFramework client, String path, List<ACL> expected) {
        int index = path.lastIndexOf('/');
        while (index > 0) {
            String parent = path.substring(0, index);
            if (!parent.isEmpty()) {
                checkPermissive(client, parent, expected);
            }
            index = parent.lastIndexOf('/');
        }
    }

    /**
     * Turns a failure of the server into an explanation of the ACL.
     *
     * <p>The server refuses to create a node with an {@code auth} identity when the client did not
     * authenticate: the exception says so, instead of leaving the operator with a bare error code.
     *
     * @param path the path of the node
     * @param e    the failure of the server
     * @return the exception to throw
     */
    public static ZkAclException refused(String path, KeeperException.InvalidACLException e) {
        return new ZkAclException(
                "The ensemble refused the ACL of " + path + ": it cannot bind the node to an "
                        + "identity, because the client did not authenticate. " + AUTH_HINT,
                e);
    }

    /**
     * @param client the client
     * @param path   the path of the node
     * @param strict whether a node that cannot be read is an error
     * @return the ACL that is stored on the node
     */
    private static List<ACL> read(CuratorFramework client, String path, boolean strict) {
        try {
            List<ACL> acl = client.getACL().forPath(path);
            return acl == null ? List.of() : acl;
        } catch (KeeperException.NoAuthException e) {
            if (strict) {
                throw new ZkAclException(
                        "The ACL of " + path + " does not grant any access to this client: the identity of the "
                                + "client and the ACL of the node do not match. " + AUTH_HINT,
                        e);
            }
            return List.of();
        } catch (KeeperException.NoNodeException e) {
            if (strict) {
                throw new IllegalStateException("The node " + path + " is gone, it cannot be checked", e);
            }
            return List.of();
        } catch (Exception e) {
            if (strict) {
                throw new IllegalStateException("Failed to read the ACL of " + path + ": " + e.getMessage(), e);
            }
            return List.of();
        }
    }

    /**
     * @param want the entry that was asked for
     * @param got  the entry that is stored
     * @return whether the two entries are the same identity
     */
    private static boolean same(ACL want, ACL got) {
        return match(List.of(want), got) != null;
    }

    /**
     * @param expected the entries that were asked for
     * @param got      the entry that is stored
     * @return the entry of {@code expected} that is the same identity as {@code got}, or
     *         {@code null} when there is none
     */
    private static ACL match(List<ACL> expected, ACL got) {
        for (ACL want : expected) {
            String scheme = want.getId().getScheme();
            if (AUTH_SCHEME.equals(scheme)) {
                // The server expands the "auth" identity into the identities that the client
                // proved, so the stored entry carries the scheme of the authentication and not the
                // one of the ACL.
                String gotScheme = got.getId().getScheme();
                if ("world".equals(gotScheme) || AUTH_SCHEME.equals(gotScheme)) {
                    continue;
                }
                String wantUser = user(want.getId().getId());
                String gotUser = user(got.getId().getId());
                if (wantUser.isEmpty() || wantUser.equals(gotUser)) {
                    return want;
                }
                continue;
            }
            if (!scheme.equals(got.getId().getScheme())) {
                continue;
            }
            String a = want.getId().getId();
            String b = got.getId().getId();
            if ("digest".equals(scheme)) {
                // The identity of the digest scheme is the hash of the credential, so only the
                // name of the user can be compared.
                if (user(a).equals(user(b))) {
                    return want;
                }
                continue;
            }
            if (a.equals(b)) {
                return want;
            }
        }
        return null;
    }

    /**
     * @param id the identity of an entry
     * @return the name of the user of the identity
     */
    private static String user(String id) {
        int index = id.indexOf(':');
        return index < 0 ? id : id.substring(0, index);
    }

    /**
     * @param permissions the letters of the permissions, separated by commas or concatenated
     * @return the permissions
     * @throws IllegalArgumentException when a letter is not a permission
     */
    private static int permissions(String permissions) {
        int value = 0;
        for (String part : permissions.split(",")) {
            String trimmed = part.trim().toLowerCase(Locale.ROOT);
            for (int i = 0; i < trimmed.length(); i++) {
                value |= permission(trimmed.charAt(i));
            }
        }
        if (value == 0) {
            throw new IllegalArgumentException("The permissions '" + permissions + "' do not grant anything");
        }
        return value;
    }

    /**
     * @param letter the letter of a permission
     * @return the permission
     * @throws IllegalArgumentException when the letter is not a permission
     */
    private static int permission(char letter) {
        switch (letter) {
            case 'c' -> {
                return ZooDefs.Perms.CREATE;
            }
            case 'd' -> {
                return ZooDefs.Perms.DELETE;
            }
            case 'r' -> {
                return ZooDefs.Perms.READ;
            }
            case 'w' -> {
                return ZooDefs.Perms.WRITE;
            }
            case 'a' -> {
                return ZooDefs.Perms.ADMIN;
            }
            default ->
                throw new IllegalArgumentException("The permission '" + letter
                        + "' is not one of c (create), d (delete), r (read), w (write) and a (admin)");
        }
    }

    /**
     * Wraps the entries of an ACL into a list that the client of ZooKeeper accepts.
     *
     * <p>The client of ZooKeeper 3.9 checks the ACL of every node it creates with
     * {@code acl.contains(null)}, and the immutable lists of the JDK ({@code List.of} and
     * {@code List.copyOf}) throw a {@link NullPointerException} when they are asked about a null
     * element. The list of the ACL therefore has to be one that tolerates it.
     *
     * @param acl the entries
     * @return the list of the entries
     */
    private static List<ACL> listOf(List<ACL> acl) {
        return Collections.unmodifiableList(new ArrayList<>(acl));
    }

    /**
     * @param acl an entry
     * @return the entry as it can be read
     */
    private static String describe(ACL acl) {
        return acl.getId().getScheme() + ":" + acl.getId().getId() + ":" + letters(acl.getPerms());
    }

    /**
     * @param acl the entries
     * @return the entries as they can be read
     */
    private static String describeAll(List<ACL> acl) {
        if (acl.isEmpty()) {
            return "no entry at all";
        }
        StringBuilder out = new StringBuilder();
        for (ACL entry : acl) {
            if (out.length() > 0) {
                out.append(", ");
            }
            out.append(describe(entry));
        }
        return out.toString();
    }

    /**
     * @param perms the permissions
     * @return the letters of the permissions
     */
    private static String letters(int perms) {
        StringBuilder out = new StringBuilder();
        if ((perms & ZooDefs.Perms.CREATE) != 0) {
            out.append('c');
        }
        if ((perms & ZooDefs.Perms.DELETE) != 0) {
            out.append('d');
        }
        if ((perms & ZooDefs.Perms.READ) != 0) {
            out.append('r');
        }
        if ((perms & ZooDefs.Perms.WRITE) != 0) {
            out.append('w');
        }
        if ((perms & ZooDefs.Perms.ADMIN) != 0) {
            out.append('a');
        }
        return out.toString();
    }
}
