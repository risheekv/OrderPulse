
package com.orderpulse;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class OrderConsumer {

    public static void main(String[] args) {

        String consumerName =
            args.length > 0 ? args[0] : "consumer-1";

        Properties properties = new Properties();

        properties.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            "localhost:9092"
        );

        properties.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            "order-projection"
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

        properties.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        try (KafkaConsumer<String, String> consumer =
                 new KafkaConsumer<>(properties)) {

            consumer.subscribe(
                Collections.singletonList("order-events")
            );

            System.out.println(
                consumerName + " started"
            );

            long deadline =
                System.currentTimeMillis() + 90_000;

            while (System.currentTimeMillis() < deadline) {

                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {

                    System.out.println("Consumer Name : "+consumerName);
                    System.out.println("OrderId : "+record.key());
                    System.out.println("Event : "+record.value());
                    System.out.println("Partition : "+record.partition());
                    System.out.println("Offset : "+record.offset());

                    System.out.println("----------------------------");
                }

                consumer.commitSync();
            }
        }
    }
}
