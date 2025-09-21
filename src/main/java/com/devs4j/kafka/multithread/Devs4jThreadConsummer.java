package com.devs4j.kafka.multithread;

import com.devs4j.kafka.consummer.Devs4jConsummer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

public class Devs4jThreadConsummer extends Thread{

    private final KafkaConsumer<String, String> consumer;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private static final Logger log = LoggerFactory.getLogger(Devs4jConsummer.class);

    public Devs4jThreadConsummer(KafkaConsumer<String, String> consumer) {
        this.consumer = consumer;
    }

    @Override
    public void run(){
        consumer.subscribe(Arrays.asList("dedvs4j-topic"));

            try{
                while(!closed.get()) {
                    ConsumerRecords<String, String> consumerRecords = consumer.poll(Duration.ofMillis(100));
                    for (ConsumerRecord<String, String> consumerRecord : consumerRecords) {
                        log.debug("Offset = {}, Partition = {}, key = {},Value = {} ",
                                consumerRecord.offset(), consumerRecord.partition(), consumerRecord.key(), consumerRecord.value());
                        if((Integer.parseInt(consumerRecord.key()) % 100000) == 0){
                            log.info("Offset = {}, Partition = {}, key = {},Value = {} ",
                                    consumerRecord.offset(), consumerRecord.partition(), consumerRecord.key(), consumerRecord.value());
                        }
                    }
                }
            }catch(WakeupException e){
                if(!closed.get()){
                    throw e;
                }
            }finally {
                consumer.close();
            }

    }


    public void shutdown(){
        closed.set(true);
        consumer.wakeup();  //Es un metodo thread save
    }
}
