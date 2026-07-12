package com.i2iacademy.kafka;

import com.i2iacademy.kafka.model.AcademicRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class RecordProducer {
    public static final String TOPIC = "academic-records-topic";

    public static void main(String[] args) {
        System.out.println("*** Starting i2i Academy Academic Record Producer ***");

        Properties settings = new Properties();
        settings.put(ProducerConfig.CLIENT_ID_CONFIG, "academic-record-producer");
        settings.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:29092");
        settings.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        settings.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "com.i2iacademy.kafka.serializer.JacksonSerializer");

        try (KafkaProducer<String, AcademicRecord> producer = new KafkaProducer<>(settings)) {
            // Generate and send 5 academic records
            AcademicRecord[] records = new AcademicRecord[]{
                    new AcademicRecord("S101", "Elif Dalmis", "Event-Driven Architecture", 95, System.currentTimeMillis()),
                    new AcademicRecord("S102", "Ali Yilmaz", "Advanced Databases", 88, System.currentTimeMillis()),
                    new AcademicRecord("S103", "Zeynep Kaya", "Continuous Integration", 92, System.currentTimeMillis()),
                    new AcademicRecord("S104", "Mehmet Demir", "Cloud Computing", 85, System.currentTimeMillis()),
                    new AcademicRecord("S105", "Fatma Sahin", "Object-Oriented Programming", 98, System.currentTimeMillis())
            };

            for (AcademicRecord record : records) {
                System.out.println(">>> Sending: " + record);
                producer.send(new ProducerRecord<>(TOPIC, record.getStudentId(), record));
                try {
                    Thread.sleep(500); // Wait briefly between messages
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        System.out.println("*** Finished Sending Academic Records ***");
    }
}
