package com.mpole.twinx_device

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.mpole.twinx_device.processor.AdamProcessor
import com.mpole.twinx_device.processor.AutonicsThdProcessor
import com.mpole.twinx_device.transport.modbus.client.ReactiveModbusClient
import com.mpole.twinx_device.processor.EocTicProcessor
import com.mpole.twinx_device.processor.GemsProcessor
import com.mpole.twinx_device.processor.SeismoWtvb02Processor
import com.mpole.twinx_device.service.KafkaProducerService
import com.mpole.twinx_device.service.RedisService
import com.mpole.twinx_device.transport.`interface`.ReactiveClient
import com.mpole.twinx_device.transport.modbus.config.ModbusConfig
import com.mpole.twinx_device.transport.modbus.type.ModbusProtocol
import com.mpole.twinx_device.transport.tcp.ReactiveTcpClient
import com.mpole.twinx_device.transport.tcp.TcpConfig
import com.mpole.twinx_library.type.DEVICE_TYPE
import kotlinx.coroutines.Job
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.boot.CommandLineRunner
import org.springframework.stereotype.Component

/*
CommandLineRunner 모든 Spring Bean 이 초기화 된 이후에 실행
* */
@Component
class DeviceMainProcessInitializer(
    private val kafkaProducerService: KafkaProducerService,
    private val redisService: RedisService,
    private val objectMapper: ObjectMapper
) : CommandLineRunner{
    private val log = LoggerFactory.getLogger(DeviceMainProcessInitializer::class.java);

    override fun run(vararg args: String?) = runBlocking {
        log.info("Bean 초기화 후 Main Process 시작")
        val activeJobs = mutableListOf<Job>()

        try {
            log.info("1️⃣ 장비 초기화 진행")
            redisService.hgetall("device:info").forEach {(k,v)->
                println("=============================")
                println("Gateway ID : ${k}")
                val value = objectMapper.convertValue(v, LinkedHashMap::class.java)
                val deviceType = DEVICE_TYPE.valueOf(value["deviceType"].toString())
                val ipAddress = value["ipAddress"]
                val port = value["port"]
                println("deviceType : ${deviceType}")
                println("ipAddress : ${ipAddress}")
                println("port : ${port}")
                println("장치목록 : ")

                val listData = value["connectedDevicesList"]
                val typeRef = object : TypeReference<List<HashMap<String, Any>>>() {}
                val connectedDevicesList: List<HashMap<String, Any>> = objectMapper.readValue(listData.toString(), typeRef)
                connectedDevicesList.forEach { println(it) }

                // 1. 장치 타입에 따라 적절한 Processor를 선택합니다.
                val processor : Processor? = when (deviceType) {
//                    DEVICE_TYPE.SEISMO -> {
//                        val config = ModbusConfig(
//                            host = ipAddress as String,
//                            port = port as Int,
//                            protocol = ModbusProtocol.RTU_OVER_TCP, // 또는 TCP
//                            timeout = 5000L,
//                            defaultSlaveId = 1
//                        )
//
//                        val client = ReactiveModbusClient(config)
//
//                        SeismoWtvb02Processor(
//                            client = client,
//                            kafkaProducerService = kafkaProducerService,
//                            deviceList = connectedDevicesList)
//                    }

//                    DEVICE_TYPE.GEMS -> {
//                        val config = ModbusConfig(
//                            host = ipAddress as String,
//                            port = port as Int,
//                            protocol = ModbusProtocol.TCP, // 또는 TCP
//                            timeout = 10000L,
//                            defaultSlaveId = 1
//                        )
//
//                        val client = ReactiveModbusClient(config)
//
//                        GemsProcessor(
//                            client = client,
//                            kafkaProducerService = kafkaProducerService,
//                            deviceList = connectedDevicesList)
//                    }

                    DEVICE_TYPE.THD -> {
                        val config = ModbusConfig(
                            host = ipAddress as String,
                            port = port as Int,
                            protocol = ModbusProtocol.RTU_OVER_TCP, // 또는 TCP
                            timeout = 10000L,
                            defaultSlaveId = 1
                        )

                        val client = ReactiveModbusClient(config)

                        AutonicsThdProcessor(
                            client = client,
                            kafkaProducerService = kafkaProducerService,
                            deviceList = connectedDevicesList)
                    }
//
//                    DEVICE_TYPE.EOC -> {
//                        val config = TcpConfig(
//                            host = ipAddress as String,
//                            port = port as Int,
//                            timeout = 10000L,
//                        )
//
//                        val client = ReactiveTcpClient(config)
//
//                        EocTicProcessor(
//                            client = client,
//                            kafkaProducerService = kafkaProducerService,
//                            deviceList = connectedDevicesList)
//                    }
//
//                    DEVICE_TYPE.ADAM -> {
//                        val config = ModbusConfig(
//                            host = "192.168.10.201",
//                            port = 502,
//                            timeout = 10000L,
//                            protocol = ModbusProtocol.TCP, // 또는 TCP
//                            defaultSlaveId = 1
//                        )
//
//                        val client = ReactiveModbusClient(config)
//
//                        AdamProcessor(
//                            client = client,
//                            kafkaProducerService = kafkaProducerService,
//                            deviceList = emptyList())
//                    }


                    else -> {
                        null
                    }
                }

                // 2. 프로세서가 생성되었다면 Flow를 시작합니다.
                if (processor != null) {
                    val job = connectAndStartProcessing(processor)
                    if (job != null ) {
                        activeJobs.add(job)
                    }
                }
            }



//            val config = ModbusConfig(
//                host = "192.168.10.201",
//                port = 502,
//                timeout = 10000L,
//                protocol = ModbusProtocol.TCP, // 또는 TCP
//                defaultSlaveId = 1
//            )
//
//            val client = ReactiveModbusClient(config)
//
//            val testProcessor : Processor = AdamProcessor(
//                client = client,
//                kafkaProducerService = kafkaProducerService,
//                deviceList = emptyList())
//
//            val job = connectAndStartProcessing(testProcessor)
//            if (job != null ) {
//                activeJobs.add(job)
//            }

            activeJobs.forEach { it.join() }
        } catch (e: Exception) {
           log.error("에러발생", e)
        }finally {
            log.info("모든 백그라운드 Job이 종료되어 애플리케이션을 종료합니다.")
        }
    }

    private suspend fun connectAndStartProcessing(processor: Processor): Job? {
        // 1. 연결 시도 (오류 무시 로직)

        val success = runCatching {
            // ReactiveModbusClient에 connect() 함수가 있다고 가정
            log.info("Client 연결 시도: ${processor::class.simpleName}")
            processor.getClient()?.connect()?.awaitSingleOrNull()
            true
        }.onFailure { e ->
            log.warn("{} Client 연결 실패: {}. 다음 장비로 진행합니다.",processor::class.simpleName ,e.message)
        }.onSuccess { a->
            log.info("{} Client 연결 성공. 다음 장비로 진행합니다.",processor::class.simpleName)
        }.isSuccess // 성공 여부를 반환

        // 2. 연결이 성공했을 경우에만 폴링 시작
        return if (success) {
            processor.startProcessing() // 이 함수는 이제 연결 로직을 포함하지 않음
        } else {
            null
        }
    }




    interface Processor {
        fun startProcessing() : Job?
        fun stopProcessing()
        fun getClient() : ReactiveClient?
    }
}