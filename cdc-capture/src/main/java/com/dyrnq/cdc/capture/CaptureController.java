package com.dyrnq.cdc.capture;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.noear.solon.annotation.Controller;
import org.noear.solon.annotation.Get;
import org.noear.solon.annotation.Inject;
import org.noear.solon.annotation.Mapping;
import org.noear.solon.annotation.Post;
import org.noear.solon.core.handle.Context;
import org.noear.solon.core.handle.MethodType;
import com.dyrnq.cdc.mysql.ColumnMeta;
import com.dyrnq.cdc.mysql.TableSchema;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * HTTP control plane of the capture side.
 *
 * <ul>
 *     <li>{@code GET  /health} — liveness probe</li>
 *     <li>{@code GET  /ready} — readiness probe (200 when the capture can do its work, 503
 *     otherwise)</li>
 *     <li>{@code GET  /status} — running status (offset, counters, queue, schema guard)</li>
 *     <li>{@code POST /pause} — pause delivery</li>
 *     <li>{@code POST /resume} — resume delivery</li>
 *     <li>{@code POST /reload-schema} — invalidate the whole table schema cache</li>
 *     <li>{@code GET  /schema?db=&table=} — inspect the table schema</li>
 * </ul>
 */
@Controller
public class CaptureController {

    private final ObjectMapper mapper = new ObjectMapper();

    @Inject
    private CaptureService service;

    @Get
    @Mapping(value = "/health", produces = "application/json")
    public String health() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", "UP");
        out.put("service", "cdc-capture");
        return write(out);
    }

    @Get
    @Mapping(value = "/ready", produces = "application/json")
    public String ready() {
        Map<String, Object> state = service.readiness();
        boolean ready = Boolean.TRUE.equals(state.get("ready"));
        if (!ready) {
            // the process is alive but it cannot do its work: the orchestrator has to know
            Context.current().status(503);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", ready ? "UP" : "DOWN");
        out.put("service", "cdc-capture");
        out.putAll(state);
        return write(out);
    }

    @Get
    @Mapping(value = "/status", produces = "application/json")
    public String status() {
        return write(service.status());
    }

    @Post
    @Mapping(value = "/pause", method = MethodType.POST, produces = "application/json")
    public String pause() {
        service.pause();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("paused", true);
        out.put(
                "hint",
                "While paused the queue fills up and blocks the binlog thread; no data is lost, but the source binlog piles up server-side");
        return write(out);
    }

    @Post
    @Mapping(value = "/resume", method = MethodType.POST, produces = "application/json")
    public String resume() {
        service.resume();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("paused", false);
        return write(out);
    }

    @Post
    @Mapping(value = "/reload-schema", method = MethodType.POST, produces = "application/json")
    public String reloadSchema() {
        service.reloadSchema();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("reloaded", true);
        return write(out);
    }

    @Get
    @Mapping(value = "/schema", produces = "application/json")
    public String schema() {
        Context ctx = Context.current();
        String db = ctx.param("db");
        String table = ctx.param("table");
        if (db == null || db.isBlank() || table == null || table.isBlank()) {
            ctx.status(400);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("error", "Both the db and table parameters must be provided");
            return write(out);
        }
        try {
            TableSchema schema = service.schema(db, table);
            if (schema == null) {
                ctx.status(404);
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("error", "Table does not exist or has no readable columns: " + db + "." + table);
                return write(out);
            }
            return write(describe(schema));
        } catch (Exception e) {
            ctx.status(500);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("error", String.valueOf(e.getMessage()));
            return write(out);
        }
    }

    private Map<String, Object> describe(TableSchema schema) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("db", schema.getDb());
        out.put("table", schema.getTable());
        out.put("primaryKeys", schema.getPrimaryKeys());
        List<Map<String, Object>> columns = new ArrayList<>();
        for (ColumnMeta column : schema.getColumns()) {
            Map<String, Object> c = new LinkedHashMap<>();
            c.put("name", column.getName());
            c.put("ordinal", column.getOrdinal());
            c.put("jdbcType", column.getJdbcType());
            c.put("typeName", column.getTypeName());
            c.put("unsigned", column.isUnsigned());
            c.put("binary", column.isBinary());
            c.put("kind", column.getKind() == null ? null : column.getKind().name());
            columns.add(c);
        }
        out.put("columns", columns);
        return out;
    }

    private String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception e) {
            return "{\"error\":\"JSON serialization failed: " + e.getMessage() + "\"}";
        }
    }
}
