package com.devs4j.kafka.callbacks;

import com.devs4j.kafka.consummer.Devs4jConsummer;
import org.apache.kafka.clients.producer.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class CallbacksProducers {

    private static final Logger log = LoggerFactory.getLogger(Devs4jConsummer.class);

    public static void main(String [] args){
        Properties props=new Properties();
        props.put("bootstrap.servers","localhost:9092");
        props.put("acks","1");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("linger.ms", "10");

        try(Producer<String, String> producer=new KafkaProducer<>(props);){
            for(int i=0; i < 10000; i++){
                producer.send(new ProducerRecord<String, String>("dedvs4j-topic", String.valueOf(i), " message"), new Callback() {
                    @Override
                    public void onCompletion(RecordMetadata recordMetadata, Exception exception) {
                        if (exception != null) {
                            log.info("There was an error {}",exception.getMessage());
                        }
                        log.info("Offset = {}, Partition = {}, Topic = {}", recordMetadata.offset(), recordMetadata.partition(), recordMetadata.topic());
                    }
                });// el .get() hace que los mensajes se envien secuencialmente
            }
            producer.flush();
        }
    }
}
