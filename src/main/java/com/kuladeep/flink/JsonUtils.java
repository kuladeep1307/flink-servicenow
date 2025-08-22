package com.kuladeep.flink;

import com.fasterxml.jackson.databind.ObjectMapper;

public class JsonUtils {
    private static final ObjectMapper mapper = new ObjectMapper();

    public static Schema fromJson(String json) {
        try {
            return mapper.readValue(json, Schema.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse JSON: " + json, e);
        }
    }

    public static String toJson(Schema schema) {
        try {
            return mapper.writeValueAsString(schema);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize object", e);
        }
    }
}
