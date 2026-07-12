package com.i2iacademy.kafka.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import java.util.Map;

public class JacksonDeserializer<T> implements Deserializer<T> {
    private final ObjectMapper objectMapper = new ObjectMapper();
    private Class<T> targetType;

    public JacksonDeserializer() {}

    public JacksonDeserializer(Class<T> targetType) {
        this.targetType = targetType;
    }

    @SuppressWarnings("unchecked")
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        String typeName = (String) configs.get("jackson.deserializer.type");
        if (typeName != null) {
            try {
                this.targetType = (Class<T>) Class.forName(typeName);
            } catch (ClassNotFoundException e) {
                throw new RuntimeException("Failed to find target deserializer type: " + typeName, e);
            }
        }
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        if (targetType == null) {
            throw new RuntimeException("Target type for deserialization not configured. " +
                    "Please set jackson.deserializer.type in properties.");
        }
        try {
            return objectMapper.readValue(data, targetType);
        } catch (Exception e) {
            throw new RuntimeException("Error deserializing JSON", e);
        }
    }

    @Override
    public void close() {}
}
