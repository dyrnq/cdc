package com.dyrnq.cdc.sink;

import java.util.LinkedHashMap;
import java.util.Map;
import org.noear.solon.annotation.Controller;
import org.noear.solon.annotation.Get;
import org.noear.solon.annotation.Inject;
import org.noear.solon.annotation.Mapping;
import org.noear.solon.annotation.Post;
import org.noear.solon.core.handle.Context;
import org.noear.solon.core.handle.MethodType;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * HTTP control plane of the sink side.
 *
 * <ul>
 *     <li>{@code GET  /health} —— liveness probe</li>
 *     <li>{@code GET  /ready} —— readiness probe (200 when the sink can land what it polls, 503
 *     otherwise)</li>
 *     <li>{@code GET  /status} —— running status (counters, subscriptions, last message)</li>
 *     <li>{@code GET  /offsets} —— committed offsets of the consumer group</li>
 *     <li>{@code POST /pause} —— pause consumption</li>
 *     <li>{@code POST /resume} —— resume consumption</li>
 * </ul>
 */
@Controller
public class SinkController {

    private final ObjectMapper mapper = new ObjectMapper();

    @Inject
    private SinkService service;

    @Get
    @Mapping(value = "/health", produces = "application/json")
    public String health() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", "UP");
        out.put("service", "cdc-sink");
        return write(out);
    }

    @Get
    @Mapping(value = "/ready", produces = "application/json")
    public String ready() {
        Map<String, Object> state = service.readiness();
        boolean ready = Boolean.TRUE.equals(state.get("ready"));
        if (!ready) {
            // the process is alive but it cannot land what it polls: the orchestrator has to know
            Context.current().status(503);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", ready ? "UP" : "DOWN");
        out.put("service", "cdc-sink");
        out.putAll(state);
        return write(out);
    }

    @Get
    @Mapping(value = "/status", produces = "application/json")
    public String status() {
        return write(service.status());
    }

    @Get
    @Mapping(value = "/offsets", produces = "application/json")
    public String offsets() {
        return write(service.offsets());
    }

    @Post
    @Mapping(value = "/pause", method = MethodType.POST, produces = "application/json")
    public String pause() {
        service.pause();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("paused", true);
        out.put("hint", "No messages are polled and no consumer offsets are committed while paused");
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

    private String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception e) {
            return "{\"error\":\"json serialization failed: " + e.getMessage() + "\"}";
        }
    }
}
