package com.dyrnq.cdc.mysql;

import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * The fixture of the tests that replay a real binlog file.
 *
 * <p>The file ({@code binlog/mysql-bin.000003}) was dumped straight out of a MySQL 8.0. The
 * schema of the table it belongs to has to exist in the local MySQL as well, otherwise the schema
 * guard of the router drops the row events: the tests that need the records are skipped when the
 * database is not reachable.
 */
final class BinlogFixture {

    static final String HOST = "127.0.0.1";

    static final int PORT = 3306;

    static final String USER = "root";

    static final String PASSWORD = "root";

    static final String DB = "cdc_fix";

    static final String TABLE = "t_order";

    static final String FILE = "binlog/mysql-bin.000003";

    private static Connection admin;

    private BinlogFixture() {
        // a utility class
    }

    /**
     * Creates the database and the table of the fixture.
     */
    static void setUp() {
        try {
            admin = DriverManager.getConnection(
                    "jdbc:mysql://" + HOST + ":" + PORT + "/?useSSL=false&allowPublicKeyRetrieval=true",
                    USER,
                    PASSWORD);
        } catch (SQLException e) {
            admin = null;
            return;
        }
        try (Statement st = admin.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + DB);
            st.execute("CREATE DATABASE " + DB);
            st.execute("USE " + DB);
            // The column set must be exactly the same as the TABLE_MAP in the binlog,
            // otherwise the schema guard would (correctly) drop the events
            st.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT, "
                    + "order_no VARCHAR(64) NOT NULL, "
                    + "amount DECIMAL(18,4) NOT NULL DEFAULT 0.0000, "
                    + "qty INT NOT NULL DEFAULT 0, "
                    + "born_at DATETIME(3) NULL, "
                    + "pay_date DATE NULL, "
                    + "biz_time TIME(3) NULL, "
                    + "payload VARBINARY(64) NULL, "
                    + "extra JSON NULL, "
                    + "status ENUM('new','paid','done') NOT NULL DEFAULT 'new', "
                    + "PRIMARY KEY(id), UNIQUE KEY uk_order_no(order_no)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
        } catch (SQLException e) {
            admin = null;
        }
    }

    /**
     * Drops the database of the fixture.
     */
    static void tearDown() {
        if (admin == null) {
            return;
        }
        try (Statement st = admin.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + DB);
        } catch (SQLException ignored) {
            // test environment cleanup, a failure does not matter
        }
        try {
            admin.close();
        } catch (SQLException ignored) {
            // ignore
        }
        admin = null;
    }

    /**
     * @return whether the local MySQL is reachable
     */
    static boolean available() {
        return admin != null;
    }

    /**
     * @return the JDBC URL of the database of the fixture
     */
    static String url() {
        return "jdbc:mysql://" + HOST + ":" + PORT + "/" + DB
                + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=UTF-8";
    }

    /**
     * @return a capture configuration that points at the local MySQL
     */
    static MySqlSourceConfig config() {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setHost(HOST);
        config.setPort(PORT);
        config.setUsername(USER);
        config.setPassword(PASSWORD);
        // the file of the fixture: the capture asks the server for it, so the router knows it
        // before the first ROTATE event
        config.setBinlogFilename("binlog.000003");
        return config;
    }

    /**
     * Reads the bytes of the fixture file.
     *
     * @return the bytes of the binlog file
     * @throws IOException when the read fails
     */
    static byte[] bytes() throws IOException {
        try (InputStream in = BinlogFixture.class.getClassLoader().getResourceAsStream(FILE)) {
            if (in == null) {
                throw new IOException("fixture not found: " + FILE);
            }
            return in.readAllBytes();
        }
    }

    /**
     * Reads the binlog events one by one out of the fixture file.
     *
     * @param tableMaps the registry that the TABLE_MAP events are read into (the router needs the
     *                  same one)
     * @return the list of events
     * @throws IOException when the read fails
     */
    static List<Event> events(TableMapRegistry tableMaps) throws IOException {
        EventDeserializer deserializer = EventDeserializerFactory.create(tableMaps.raw());
        byte[] bytes = bytes();
        // Skip the 4 bytes of the binlog file header
        ByteArrayInputStream stream = new ByteArrayInputStream(Arrays.copyOfRange(bytes, 4, bytes.length));
        List<Event> out = new ArrayList<>();
        while (true) {
            Event event = deserializer.nextEvent(stream);
            if (event == null) {
                break;
            }
            out.add(event);
        }
        return out;
    }
}
