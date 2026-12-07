package com.dyrnq.cdc.ha.zookeeper;

/**
 * The layout of the ZooKeeper nodes.
 *
 * <p>Two trees are used:
 *
 * <pre>{@code
 * /cdc/<sourceId>/offset                 the shared offset (a persistent znode)
 * /cdc/<sourceId>/offset-term            the token of the leadership (a persistent znode)
 * /cdc/<sourceId>/offset-term/id-<token> the identity of the term (a persistent znode)
 * /cdc-capture:<host>:<port>/           the candidates of the election (ephemeral sequential znodes)
 * }</pre>
 *
 * <p>The token of the leadership is a znode of its own, so that it does not travel with the backup
 * of the offset.
 *
 * <p>The identity of the term is a child of the znode of the token: it is a token that is never
 * reused, and it is part of the condition of the write of the offset. The version of the data of
 * the znode of the token is not enough on its own, because the version of a znode that was deleted
 * and created again starts over at zero.
 *
 * <p>The path of the offset node is an option of the offset storage, the root of the election is
 * the name of the lock (the contract level name of the resource that is competed for: the name of
 * the MySQL lock, the path of the znode, the key of etcd, ...).
 */
public final class ZkPaths {

    /**
     * The root of the offset nodes.
     */
    public static final String DEFAULT_ROOT = "/cdc";

    /**
     * The name of the offset node under the root.
     */
    public static final String OFFSET_NODE = "offset";

    /**
     * The suffix of the node that holds the token of the leadership.
     */
    public static final String TERM_SUFFIX = "-term";

    private ZkPaths() {}

    /**
     * Builds the default path of the offset node of a source.
     *
     * @param sourceId the identity of the stream, e.g. {@code 10.0.0.9:3306}
     * @return the path, e.g. {@code /cdc/10.0.0.9:3306/offset}
     */
    public static String defaultOffsetPath(String sourceId) {
        return DEFAULT_ROOT + "/" + segment(sourceId) + "/" + OFFSET_NODE;
    }

    /**
     * Builds the path of the node that holds the token of the leadership of an offset node.
     *
     * <p>The node is a sibling of the offset node: the token has to be a record of its own, so
     * that the backup and the restore of the offset do not move it.
     *
     * @param offsetPath the path of the node of the offset
     * @return the path of the node of the token, e.g. {@code /cdc/10.0.0.9:3306/offset-term}
     */
    public static String termPath(String offsetPath) {
        if (offsetPath == null || offsetPath.isBlank()) {
            throw new IllegalArgumentException("The path of the offset node must not be empty");
        }
        return offsetPath + TERM_SUFFIX;
    }

    /**
     * Normalizes the name of the lock into a path of the election.
     *
     * <p>The name of the lock is contract level: it is the name of the MySQL lock, the path of the
     * znode or the key of etcd. Only the ZooKeeper implementation turns it into a path.
     *
     * @param lockName the name of the lock, e.g. {@code cdc-capture:10.0.0.9:3306}
     * @return the path, e.g. {@code /cdc-capture:10.0.0.9:3306}
     */
    public static String electionPath(String lockName) {
        if (lockName == null || lockName.isBlank()) {
            throw new IllegalArgumentException("The name of the lock must not be empty");
        }
        String path = lockName.trim();
        if (!path.startsWith("/")) {
            path = "/" + path;
        }
        while (path.length() > 1 && path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        return path;
    }

    /**
     * Makes a value usable as a segment of a path.
     *
     * <p>ZooKeeper rejects the paths that contain an empty segment ({@code //}), a relative segment
     * ({@code .} or {@code ..}) or a trailing slash. The identity of a source is a host and a port,
     * so it never contains any of them — but the value comes from the configuration, so it is
     * sanitized instead of trusted.
     *
     * @param value the value, e.g. {@code 10.0.0.9:3306}
     * @return a safe path segment
     */
    public static String segment(String value) {
        if (value == null || value.isBlank()) {
            return "_";
        }
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '/' || c == '\\' || c < 0x20) {
                sb.append('_');
            } else {
                sb.append(c);
            }
        }
        String segment = sb.toString();
        if (".".equals(segment) || "..".equals(segment)) {
            return "_";
        }
        return segment;
    }
}
