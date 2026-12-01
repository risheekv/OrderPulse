
package com.orderpulse;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import tools.jackson.databind.ObjectMapper;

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

            ObjectMapper objectMapper = new ObjectMapper();

            OrderEvent[] events = {
                new OrderEvent("evt-ORD-101-1", "ORD-101", "ORDER_CREATED", 1),
                new OrderEvent("evt-ORD-101-2", "ORD-101", "PAYMENT_COMPLETED", 2),
                new OrderEvent("evt-ORD-101-3", "ORD-101", "ORDER_SHIPPED", 3),

                new OrderEvent("evt-ORD-202-1", "ORD-202", "ORDER_CREATED", 1),
                new OrderEvent("evt-ORD-202-2", "ORD-202", "PAYMENT_COMPLETED", 2),

                new OrderEvent("evt-ORD-303-1", "ORD-303", "ORDER_CREATED", 1)
            };

            for (OrderEvent event : events) {

                String json = objectMapper.writeValueAsString(event);

                ProducerRecord<String, String> record =
                    new ProducerRecord<>(
                        "order-events",
                        event.getOrderId(),
                        json
                    );

                RecordMetadata metadata = producer.send(record).get();

                System.out.println(
                    "Event ID: " + event.getEventId()
                    + " | Order: " + event.getOrderId()
                    + " | Partition: " + metadata.partition()
                    + " | Offset: " + metadata.offset()
                );
            }
        }
    }
}
