package com.orderpulse;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public class OrderPulseApplication {

    public static void main(String[] args) throws Exception {

        Properties properties = new Properties();

        properties.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            "localhost:9092"
        );

        properties.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );

        properties.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );

        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        try (KafkaProducer<String, String> producer =
                 new KafkaProducer<>(properties)) {

                        String[][] events = {
                {"ORD-101", "ORDER_CREATED|sequence=1"},
                {"ORD-101", "PAYMENT_COMPLETED|sequence=2"},
                {"ORD-101", "ORDER_SHIPPED|sequence=3"},
                {"ORD-202", "ORDER_CREATED|sequence=1"},
                {"ORD-202", "PAYMENT_COMPLETED|sequence=2"},
                {"ORD-303", "ORDER_CREATED|sequence=1"}
            };

            for (String[] event : events) {

                String orderId = event[0];
                String eventPayload = event[1];

                ProducerRecord<String, String> record =
                    new ProducerRecord<>("order-events", orderId, eventPayload);

                RecordMetadata metadata = producer.send(record).get();

                System.out.println(
                    "Order: " + orderId +
                    " | Event: " + eventPayload +
                    " | Partition: " + metadata.partition() +
                    " | Offset: " + metadata.offset()
                );
            }
        }
    }
}
