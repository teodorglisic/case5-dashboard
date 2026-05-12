package test.demo.case5kafkadashboard;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.MalformedURLException;
import java.time.Duration;
import java.util.*;

@Service
public class WebService {

    Properties props = new Properties();
    KafkaConsumer<String, String> consumer;
    TopicPartition partition;

    public WebService() {

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "192.168.111.10:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "streams-position" + Math.random());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        consumer = new KafkaConsumer<>(props);
        partition = new TopicPartition("delays", 0);
        consumer.assign(Collections.singletonList(partition));

        consumer.seekToEnd(Collections.singletonList(partition));
    }

    public List getFromDelaysTopic() {
        List<String> results = new ArrayList<>();
        long endOffset = consumer.position(partition);
        System.out.println("Starting from offset: " + endOffset);

        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
        System.out.println("Polled " + records.count() + " records");
        for (ConsumerRecord<String, String> record : records) {
            System.out.println("offset=" + record.offset() + " value=" + record.value());
            if (record.key().contains("group2") && record.key() != null) {
                results.add(record.value());
            }

        }

        return results;

    }
}
