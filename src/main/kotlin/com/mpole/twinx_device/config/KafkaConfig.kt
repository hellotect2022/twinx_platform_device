package com.mpole.twinx_device.config

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.core.scheduler.Schedulers
import reactor.kafka.receiver.ReceiverOptions
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderOptions

@Configuration
class KafkaConfig(private val kafkaProperties: KafkaProperties) {
    init {
        println("===== ✅ Kafka 설정 초기화 =====");
    }
    /**
     * Producer 설정을 기반으로 SenderOptions Bean을 생성합니다.
     */
    @Bean
    fun senderOptions(): SenderOptions<String, String> {
        // Spring Boot의 KafkaProperties에서 Producer 설정을 가져옵니다.
        val producerProps = kafkaProperties.buildProducerProperties()

        // Reactor Kafka의 SenderOptions를 생성합니다.
        return SenderOptions.create<String, String>(producerProps)
            // 비동기 전송 결과를 처리할 스케줄러를 지정할 수 있습니다.
            .scheduler(Schedulers.boundedElastic())
    }

    /**
     * SenderOptions를 기반으로 KafkaSender Bean을 생성합니다.
     * KafkaProducerService에서 이 Bean을 주입받아 메시지를 발행합니다.
     */
    @Bean
    fun kafkaSender(senderOptions: SenderOptions<String, String>): KafkaSender<String, String> {
        return KafkaSender.create(senderOptions)
    }

    // =============================
    // 2. Consumer 설정 (ReceiverOptions Bean)
    // =============================
    @Bean
    fun receiverOptions(): ReceiverOptions<String, String> {
        // Spring Boot의 KafkaProperties에서 Consumer 설정을 가져옵니다.
        val consumerProps = kafkaProperties.buildConsumerProperties()

        // 필수 설정이 누락되지 않도록 수동으로 추가하거나 확인합니다.
        consumerProps[ConsumerConfig.CLIENT_ID_CONFIG] = kafkaProperties.consumer.groupId

        // ReceiverOptions를 생성하고 토픽 구독에 사용할 준비를 합니다.
        return ReceiverOptions.create<String, String>(consumerProps)
        // 구독할 토픽 목록은 Consumer Service에서 ReceiverOptions를 사용하여 동적으로 지정하는 것이 일반적입니다.
    }

}