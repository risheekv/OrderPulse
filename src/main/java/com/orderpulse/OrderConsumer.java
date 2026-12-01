
package com.orderpulse;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import tools.jackson.databind.ObjectMapper;

public class OrderConsumer {

    public static void main(String[] args) throws Exception {

        String consumerName =
            args.length > 0 ? args[0] : "consumer-1";

        Properties properties = new Properties();

        properties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            "localhost:9092"
        );

        // New group to isolate our database integration experiment.
        properties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            "order-projection-db"
        );

        properties.put(
            ConsumerConfig.CLIENT_ID_CONFIG,
            consumerName
        );

        properties.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName()
        );

        properties.put(
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName()
        );

        properties.put(
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            "false"
        );

        // Ignore historical string-format messages.
        // This applies because this is a new consumer group.
        properties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "latest"
        );

        ObjectMapper objectMapper = new ObjectMapper();
        OrderRepository repository = new OrderRepository();

        try (KafkaConsumer<String, String> consumer =
                 new KafkaConsumer<>(properties)) {

            consumer.subscribe(
                Collections.singletonList("order-events")
            );

            System.out.println(consumerName + " started");

            long deadline =
                System.currentTimeMillis() + 90_000;

            while (System.currentTimeMillis() < deadline) {

                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {

                    OrderEvent event = objectMapper.readValue(
                        record.value(),
                        OrderEvent.class
                    );

                    boolean processed =
                        repository.processEvent(event);

                    System.out.println(
                        "Order: " + event.getOrderId()
                        + " | Event: " + event.getEventType()
                        + " | Event ID: " + event.getEventId()
                        + " | Partition: " + record.partition()
                        + " | Offset: " + record.offset()
                        + " | Result: "
                        + (processed ? "PROCESSED" : "DUPLICATE_SKIPPED")
                    );
                }

                // Commit only after the entire batch succeeds.
                consumer.commitSync();
            }
        }
    }
}
