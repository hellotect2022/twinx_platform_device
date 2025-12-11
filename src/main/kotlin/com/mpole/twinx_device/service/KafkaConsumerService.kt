package com.mpole.twinx_device.service

import org.springframework.stereotype.Service
import reactor.kafka.receiver.ReceiverOptions

@Service
class KafkaConsumerService(
    private val receiverOptions: ReceiverOptions<String, String>
) {
}