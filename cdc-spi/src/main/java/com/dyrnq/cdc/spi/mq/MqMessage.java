package com.dyrnq.cdc.spi.mq;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A single MQ message to be produced or already consumed.
 */
public class MqMessage {

    /**
     * Topic name.
     */
    private String topic;

    /**
     * Message key (the encoded values of the primary key, the identity of the row); may be
     * {@code null}.
     */
    private String key;

    /**
     * Message value (UTF-8 JSON bytes).
     */
    private byte[] value;

    /**
     * Message headers; the key order is preserved to ease manual troubleshooting.
     */
    private Map<String, String> headers = new LinkedHashMap<>();

    public MqMessage() {}

    public MqMessage(String topic, String key, byte[] value, Map<String, String> headers) {
        this.topic = topic;
        this.key = key;
        this.value = value;
        if (headers != null) {
            this.headers = headers;
        }
    }

    /**
     * @return topic name
     */
    public String getTopic() {
        return topic;
    }

    /**
     * @param topic topic name
     */
    public void setTopic(String topic) {
        this.topic = topic;
    }

    /**
     * @return message key
     */
    public String getKey() {
        return key;
    }

    /**
     * @param key message key
     */
    public void setKey(String key) {
        this.key = key;
    }

    /**
     * @return message value
     */
    public byte[] getValue() {
        return value;
    }

    /**
     * @param value message value
     */
    public void setValue(byte[] value) {
        this.value = value;
    }

    /**
     * @return message headers
     */
    public Map<String, String> getHeaders() {
        return headers;
    }

    /**
     * @param headers message headers
     */
    public void setHeaders(Map<String, String> headers) {
        this.headers = headers;
    }

    /**
     * @param name header name
     * @return the header value, or {@code null} when absent
     */
    public String header(String name) {
        return headers == null ? null : headers.get(name);
    }
}
