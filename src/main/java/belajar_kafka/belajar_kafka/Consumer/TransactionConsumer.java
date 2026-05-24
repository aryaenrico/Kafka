package belajar_kafka.belajar_kafka.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class TransactionConsumer {
    public static void main(String[] args) {

        String partionName = args.length > 0 ? args[0] : "Consumer";

        // list of props
        Properties properties =new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        //consumer group
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "transaction-group");

        // inisiate object consumer
        KafkaConsumer<String,String> consumer = new KafkaConsumer<>(properties);

        // subscibe topic
        consumer.subscribe(List.of("transaction-topic"));

        // watch message from topic
        while (true){
            ConsumerRecords<String,String> record = consumer.poll(Duration.ofSeconds(1));

            // action when data received
            record.forEach(data->{
                System.out.println(
                        partionName +
                                 " | Partition="
                                + data.partition()
                                + " | Offset="
                                + data.offset()
                                + " | Key="
                                + data.key()
                                + " | Value="
                                + data.value());

            });
        }

}
}
