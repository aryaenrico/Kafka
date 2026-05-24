package belajar_kafka.belajar_kafka.Producer;

import belajar_kafka.belajar_kafka.Model.Transaction;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ExecutionException;

public class TransactionProducer {
    public static void main(String[] args) throws JsonProcessingException, ExecutionException, InterruptedException {
        // setup kafka producer
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        properties.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");

        properties.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");

        //object producer
        KafkaProducer<String,String> producer = new KafkaProducer<>(properties);

        Random rand = new Random();

        ObjectMapper mapper = new ObjectMapper();

        // simulate send data from producer java
        for (int i=1; i<=11;i++){
            String no_rekening = "7927927928";
            String recid = "FT"+(rand.nextInt(10));
            int amount = 10+i;

            Transaction transaction = new Transaction(recid,no_rekening,amount);
            String json = mapper.writeValueAsString(transaction);

            //send data from producer
            ProducerRecord<String,String> record = new ProducerRecord<>("transaction-topic",recid,json);
            producer.send(record).get();
        }
        producer.flush();
        producer.close();

    }
}
