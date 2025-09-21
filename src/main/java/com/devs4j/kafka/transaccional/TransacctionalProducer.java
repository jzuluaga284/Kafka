package com.devs4j.kafka.transaccional;

import com.devs4j.kafka.consummer.Devs4jConsummer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class TransacctionalProducer {

    private static final Logger log = LoggerFactory.getLogger(TransacctionalProducer.class);

    public static void main(String []  args){
        Properties props=new Properties();
        props.put("bootstrap.servers","localhost:9092");
        props.put("acks","all");
        props.put("transactional.id","dedvs4j-producer-id");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("linger.ms", "10");

        try(Producer<String, String> producer=new KafkaProducer<>(props);){
            try {
                producer.initTransactions();
                producer.beginTransaction();
                for (int i = 0; i < 100000; i++) {
                    producer.send(new ProducerRecord<String, String>("dedvs4j-topic", String.valueOf(i), " message"));// el .get() hace que los mensajes se envien secuencialmente
                    if(1 == 50000){
                        throw new Exception("Unexpected Exception"); //Simulacion de error para validar producer.abortTransaction();
                    }
                }
                producer.commitTransaction();
                producer.flush();
            }catch(Exception e){
                log.error("Error",e);
                producer.abortTransaction();
            }
        }
    }
}
