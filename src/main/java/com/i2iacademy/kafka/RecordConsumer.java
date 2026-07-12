package com.i2iacademy.kafka;

import com.i2iacademy.kafka.model.AcademicRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class RecordConsumer {
    public static final String TOPIC = "academic-records-topic";

    public static void main(String[] args) {
        System.out.println("*** Starting i2i Academy Academic Record Consumer ***");

        Properties settings = new Properties();
        settings.put(ConsumerConfig.GROUP_ID_CONFIG, "academic-record-consumer-group");
        settings.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:29092");
        settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        settings.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        settings.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        settings.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        settings.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "com.i2iacademy.kafka.serializer.JacksonDeserializer");
        settings.put("jackson.deserializer.type", "com.i2iacademy.kafka.model.AcademicRecord");

        try (KafkaConsumer<String, AcademicRecord> consumer = new KafkaConsumer<>(settings)) {
            consumer.subscribe(Collections.singletonList(TOPIC));

            System.out.println("Subscribed to topic: " + TOPIC);
            System.out.println("Waiting for records... Press Ctrl+C to stop.");

            int recordCount = 0;
            while (true) {
                ConsumerRecords<String, AcademicRecord> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, AcademicRecord> record : records) {
                    recordCount++;
                    System.out.printf("<<< Received Record #%d [Partition: %d, Offset: %d]:%n",
                            recordCount, record.partition(), record.offset());
                    System.out.println("    Key: " + record.key());
                    System.out.println("    Value: " + record.value());
                }
            }
        }
    }
}
