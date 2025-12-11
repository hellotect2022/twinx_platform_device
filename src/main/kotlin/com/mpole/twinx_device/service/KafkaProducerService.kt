package com.mpole.twinx_device.service

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.reactive.awaitFirst
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.stereotype.Service
import reactor.core.publisher.Mono
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord

@Service
class KafkaProducerService(
    private val kafkaSender: KafkaSender<String, String>
) {
    private val TOPIC = "test"

    suspend fun publishMessage(topic: String, key:String, value:String): String = withContext(Dispatchers.IO) {
        val producerRecord = ProducerRecord(topic, key, value)
        val senderRecord = SenderRecord.create(producerRecord, key)

        val senderResult = kafkaSender.send(Mono.just(senderRecord)).awaitFirst()

        senderResult.toString()
    }
}