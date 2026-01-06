package com.mpole.twinx_device.processor

import com.fasterxml.jackson.databind.JsonNode
import com.mpole.twinx_device.DeviceMainProcessInitializer
import com.mpole.twinx_device.dto.gems.*
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse
import com.mpole.twinx_device.transport.modbus.client.ReactiveModbusClient
import com.mpole.twinx_device.service.KafkaProducerService
import com.mpole.twinx_library.utils.JsonHelper
import kotlinx.coroutines.*
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.reactor.awaitSingle
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Duration
import java.time.OffsetDateTime
import java.util.*

class GemsProcessor(
    private val client: ReactiveModbusClient,
    private val kafkaProducerService: KafkaProducerService,
    private val pollIntervalMs: Long = 1000L,
    private val deviceList: List<HashMap<String,Any>>
) : DeviceMainProcessInitializer.Processor {

    private val log = LoggerFactory.getLogger(GemsProcessor::class.java);

    // 코루틴 스코프 생성
    private val processorScope = CoroutineScope(Dispatchers.IO+ SupervisorJob())
    private var pollingJob: Job? = null
    private var lastRunTime: OffsetDateTime? = null

    @Volatile
    private var running = false

    override fun startProcessing(): Job? {
        pollingJob = processorScope.launch {
            // 첫 실행 시점을 목표 주기 시간의 정각에 맞추기 위한 초기 지연 시간 계산 (옵션)
            val initialDelayMs: Long = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)
            delay(initialDelayMs)

            while (isActive) {
                val startTime = System.currentTimeMillis()
                // 1. 🌟 현재 시간을 기록하고 이전 시간과의 차이를 계산합니다.
                val currentTime = checkTimeInterval()
                // 1. 연결 상태 확인 및 재연결
                checkConnection()

                for (device in deviceList) {
                    try {
                        processSingleDevice(device, currentTime)

                    } catch (e: Exception) {
                        log.error("${this::class.simpleName} 처리 중 오류", e)
                    }
                }

                val timeTaken = System.currentTimeMillis() - startTime
                val sleepTime = (pollIntervalMs - timeTaken).coerceAtLeast(0L)
                if (timeTaken > pollIntervalMs) {
                    log.warn("폴링 시간이 주기보다 깁니다! 소요시간: ${timeTaken}ms")
                }
                delay(sleepTime)
            }
        }
        return pollingJob
    }

    // 개별 장치 한 대에 대한 4번의 Modbus 요청 처리
    suspend fun processSingleDevice(device: HashMap<String, Any>, currentTime: OffsetDateTime) {
        val deviceId = device["id"] as Int
        val feeder = (device["meta_data"] as HashMap<*, *>)["feeder"] as Int

        try {
            // 주소 및 카운트 설정
            val addr1 = DATA_MAP.DATA_MAP_2420_ADDRESS_LIST[feeder - 1]
            val addr3 = DATA_MAP.DATA_MAP_8000_ADDRESS_LIST[feeder - 1]
            val totalCount1 = totalRegisterCount(DATA_MAP.DATA_MAP_2420)
            val totalCount3 = totalRegisterCount(DATA_MAP.DATA_MAP_8000)

            // 순차적으로 Modbus 읽기 (타임아웃 1초 적용)
            val res1 = client.readInputRegisters(addr1, totalCount1, feeder)
                .timeout(Duration.ofMillis(1000)).awaitSingle()

            // 2, 4번은 코드상 ModbusResponse() 빈 객체 처리 중이셨으므로 유지
            val res2 = ModbusResponse()

            val res3 = client.readInputRegisters(addr3, totalCount3, feeder)
                .timeout(Duration.ofMillis(1000)).awaitSingle()

            val res4 = ModbusResponse()

            // 데이터 디코딩 및 전송
            val responseList = listOf(res1, res2, res3, res4)

            val registers1 = responseList[0].data?.toIntArray()
            val registers3 = responseList[2].data?.toIntArray()

            val decoded2420 = decodeModbusData(registers1, DATA_MAP.DATA_MAP_2420)
            val decoded8000 = decodeModbusData(registers3, DATA_MAP.DATA_MAP_8000)

            val map2420 = convertToValueMap(decoded2420)
            val map8000 = convertToValueMap(decoded8000)

            val totalData = TotalData().apply {
                feederNumber = feeder
            }

            // 기존 맵핑 로직 사용 (map6000, map9000은 빈 맵 전달)
            mapToTotalData(totalData, map2420, emptyMap(), map8000, emptyMap())
            publishToKafka(deviceId, feeder, totalData, currentTime)
        } catch (e: Exception) {
            log.error("장치 $deviceId (Feeder $feeder) 데이터 읽기 실패: ${e.message}")
        }
    }

    // 연결 상태를 체크하고 끊겼으면 재연결합니다.
    private suspend fun checkConnection() {
        val channel = client.getNettyChannel() // ReactiveModbusClient에 channel 접근 메서드 필요
        if (channel == null || !channel.isActive) {
            log.warn("Modbus 클라이언트 연결 끊김. 재연결 시도 중...")
            try {
                client.connect().awaitSingle()
                log.info("Modbus 재연결 성공")
            } catch (e: Exception) {
                log.error("Modbus 재연결 실패: ${e.message}")
                throw e // 루프에서 catch 하여 delay 후 다시 시도하게 함
            }
        }
    }
//    override fun startProcessing(): Job? {
//        pollingJob = processorScope.launch {
//            // 첫 실행 시점을 목표 주기 시간의 정각에 맞추기 위한 초기 지연 시간 계산 (옵션)
//            val initialDelayMs: Long = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)
//
//            Flux
//                .interval(Duration.ofMillis(initialDelayMs),Duration.ofMillis(pollIntervalMs)) // 지연시간, delay
//                .flatMap {
//                    // 1. 🌟 현재 시간을 기록하고 이전 시간과의 차이를 계산합니다.
//                    val currentTime = checkTimeInterval()
//
//                    val requests = deviceList.map { device->
//                        val feeder = (device.get("meta_data") as HashMap<String?, Any?>).get("feeder") as Int
//                        val deviceId = device.get("id") as Int
//
//                        // ALL Measurement table
//                        val totalCount = totalRegisterCount(DATA_MAP.DATA_MAP_2420);
//                        // Demand Table
//                        val totalCount2 = totalRegisterCount(DATA_MAP.DATA_MAP_6000);
//                        // Received KWh table
//                        val totalCount3 = totalRegisterCount(DATA_MAP.DATA_MAP_8000);
//                        // gems3500., export energy
//                        val totalCount4 = totalRegisterCount(DATA_MAP.DATA_MAP_9000);
//
//                        val addr1 = DATA_MAP.DATA_MAP_2420_ADDRESS_LIST[feeder - 1]
//                        val addr2 = DATA_MAP.DATA_MAP_6000_ADDRESS_LIST[feeder - 1]
//                        val addr3 = DATA_MAP.DATA_MAP_8000_ADDRESS_LIST[feeder - 1]
//                        val addr4 = DATA_MAP.DATA_MAP_9000_ADDRESS_LIST[feeder - 1]
//
//                        // 1. 초기 리스트를 가진 Mono로 시작 (이 리스트에 4개의 응답을 차례로 담을 것입니다)
//                        val chainedRequestsMono = Mono.just(emptyList<ModbusResponse>())
//                            .flatMap {list ->
//                                client.readInputRegisters(addr1, totalCount, feeder).map { response->list+response }
//                            }
//                            .flatMap { list->
//                                //client.readInputRegisters(addr2, totalCount2, feeder).map { response->list+response }
//                                Mono.just(list+ModbusResponse())
//                            }
//                            .flatMap { list->
//                                client.readInputRegisters(addr3, totalCount3, feeder).map { response->list+response }
//                            }
//                            .flatMap { list->
//                                //client.readInputRegisters(addr4, totalCount4, feeder).map { response->list+response }
//                                Mono.just(list+ModbusResponse())
//                            }
//
//                        chainedRequestsMono.map { responseList ->
//                            Triple(deviceId, responseList, currentTime)
//                        }
//
//                    }
//
//                    Flux.concat(requests) // 모든 요청을 병렬 실행
//                        //.collectList() // 12개의 장치 모두를 수집 하지 않고 그때그때 마다 보낸다.
//                        .onErrorResume { error ->
//                            println("Error in concurrent reading: ${error.message}")
//                            //Mono.just(emptyList()) // 오류 발생 시 빈 리스트 반환
//                            Flux.empty()
//                        }
//                }
//                .asFlow()
//                .collect { (deviceId, responseList, time) -> // (responseList로 이름을 변경했습니다)
//                    // 🌟 이 블록은 장치 1 요청이 완료되는 즉시 실행됩니다.
//                    // 장치 2 요청이 시작되기 전에 장치 1의 로직이 완료됩니다.
//                    try {
////                        println("--- 장치 $deviceId 처리 시작 ---")
////                        println(time)
////                        println(responseList)
//
//                        val registers1 = responseList[0].data?.toIntArray()
//                        val registers2 = responseList[1].data?.toIntArray()
//                        val registers3 = responseList[2].data?.toIntArray()
//                        val registers4 = responseList[3].data?.toIntArray()
//
//                        val decoded2420: List<DecodedValue>? = decodeModbusData(registers1, DATA_MAP.DATA_MAP_2420)
//                        val decoded6000: List<DecodedValue>? = decodeModbusData(registers2, DATA_MAP.DATA_MAP_6000)
//                        val decoded8000: List<DecodedValue>? = decodeModbusData(registers3, DATA_MAP.DATA_MAP_8000)
//                        val decoded9000: List<DecodedValue>? = decodeModbusData(registers4, DATA_MAP.DATA_MAP_9000)
//
//                        // 🌟 3. List를 Map으로 변환 (여기서 딱 한 번만 스트림 처리)
//                        val map2420: Map<String, Double> = convertToValueMap(decoded2420)
//                        val map6000: Map<String, Double> = convertToValueMap(decoded6000)
//                        val map8000: Map<String, Double> = convertToValueMap(decoded8000)
//                        val map9000: Map<String, Double> = convertToValueMap(decoded9000)
//
//                        // 🌟 5. DTO 객체 생성 및 리스트에 추가 (핵심)
//                        //val result: FeederData = FeederData()
//                        val totalData: TotalData = TotalData()
//                        totalData.feederNumber = responseList[0].slaveId!!
//                        //result.totalData = totalData
//
////                        val rPhase: PhaseData = PhaseData()
////                        val sPhase: PhaseData = PhaseData()
////                        val tPhase: PhaseData = PhaseData()
////                        result.phases =
////                            mapOf(
////                                "R" to rPhase,
////                                "S" to sPhase,
////                                "T" to tPhase
////                            )
//
//                        mapToTotalData(totalData, map2420, map6000, map8000, map9000)
////                        mapToPhaseData(rPhase, map2420, map6000, "r") // Phase 1
////                        mapToPhaseData(sPhase, map2420, map6000, "s") // Phase 2
////                        mapToPhaseData(tPhase, map2420, map6000, "t") // Phase 3
//
//
//                        //allFeederData.add(result);
//                        publishToKafka(deviceId,responseList[0].slaveId!!,totalData,time)
//
//                        //log.info("{} 데이터 ",result.getTotalData().getFeederNumber());
////                        val rootNode = JsonHelper.getIstance().createObjectNode()
////                        rootNode.put("id", UUID.randomUUID().toString())
////                        rootNode.put("device_id", deviceId)
////                        rootNode.put("type", "gems")
////                        rootNode.put("feederNumber",responseList[0].slaveId!!)
////                        rootNode.set<JsonNode?>("value", JsonHelper.getIstance().valueToTree<JsonNode?>(result))
////                        rootNode.put("ins_time", time.toString())
////
////                        //kafkaProducerService.publishMessage("test","gems",rootNode.toString())
////                        val resultString = JsonHelper.toJson(rootNode)
////                        log.debug("{} 데이터: {}", result.totalData?.feederNumber, resultString.substring(0,20))
////                        kafkaProducerService.publishMessage("sensor","gems",resultString)
//
//
//                    }catch (e: Exception) {
//                        log.error("${this::class.simpleName} 처리 중 오류",e)
//                    }
//
//                }
//        }
//
//        return pollingJob
//    }

    suspend fun publishToKafka(deviceId:Int, slaveId:Int, result: TotalData, time: OffsetDateTime) {
        val rootNode = JsonHelper.getIstance().createObjectNode()
        rootNode.put("id", UUID.randomUUID().toString())
        rootNode.put("device_id", deviceId)
        rootNode.put("type", "gems")
        rootNode.put("feederNumber",slaveId)
        rootNode.set<JsonNode?>("value", JsonHelper.getIstance().valueToTree<JsonNode?>(result))
        rootNode.put("ins_time", time.toString())

        val resultString = JsonHelper.toJson(rootNode)
        log.debug("{} 데이터: {}", result.feederNumber, resultString)
        kafkaProducerService.publishMessage("sensor","gems",resultString)
    }


    fun checkTimeInterval() : OffsetDateTime {
        val currentTime = OffsetDateTime.now()
        lastRunTime?.let { previousTime ->
            log.info("[${this::class.simpleName}] 폴링 간격: {} ms", Duration.between(previousTime, currentTime).toMillis() )
        }
        // 2. 🌟 lastRunTime을 현재 시간으로 업데이트합니다.
        lastRunTime = currentTime
        return currentTime
    }

    override fun stopProcessing() {
        try {
            pollingJob?.cancel()
            processorScope.cancel()
        }finally {
            try {
                client.disconnect()
            }catch (e: Exception) {
                log.error("reactiveModbus client 해제시 오류",e)
            }
        }
    }

    override fun getClient(): ReactiveModbusClient? {
        return this.client
    }

    private fun totalRegisterCount(dataMapItemList : List<DataMapItem>) :Int {
        return dataMapItemList.sumOf { it.count }
    }

    private fun decodeModbusData(
        registers: IntArray?,
        dataMapItemList: List<DataMapItem>
    ): MutableList<DecodedValue>? {
        val validData = registers ?: return null

        val results: MutableList<DecodedValue> = ArrayList<DecodedValue>()
        val buffer = ByteBuffer.allocate(registers.size * 2)

        // Modbus는 일반적으로 Big-Endian Word Order (MSW-LSW)를 사용한다고 가정
        buffer.order(ByteOrder.BIG_ENDIAN)

        // 1. 16비트 정수 배열을 2바이트씩 ByteBuffer에 채움 (워드 순서: Big Endian)
        for (reg in registers) {
            buffer.putShort(reg.toShort())
        }
        buffer.flip() // 읽기 모드로 전환

        var currentByteIndex = 0

        for (item in dataMapItemList) {
            var rawValue: Any? = null
            var finalValue = 0.0

            try {
                // 버퍼의 위치를 현재 데이터의 시작점으로 설정
                buffer.position(currentByteIndex)

                // 2. 데이터 타입에 따라 디코딩 수행
                if (item.type.equals("UINT16")) {
                    rawValue = buffer.getShort().toInt() and 0xFFFF // UINT16 (Java int로 읽음)
                } else if (item.type.equals("INT16")) {
                    rawValue = buffer.getShort().toInt() // INT16 (Java int로 읽음)
                } else if (item.type.equals("UINT32")) {
                    // UINT32는 Java long으로 읽어야 오버플로우 방지
                    rawValue = buffer.getInt().toLong() and 0xFFFFFFFFL
                } else if (item.type.equals("INT32")) {
                    rawValue = buffer.getInt() // INT32 (Java int로 읽음)
                } else {
                    rawValue = "Unsupported Type: " + item.type
                }

                // 3. 스케일 적용
                if (rawValue is Number) {
                    finalValue = (rawValue as Number).toDouble() / item.scale
                } else {
                    // 오류 메시지나 지원되지 않는 타입은 그대로 문자열로 유지
                    finalValue = 0.0
                }
            } catch (e: java.lang.Exception) {
                rawValue = "Decoding Error: " + e.message
                finalValue = 0.0
            }

            // 4. 다음 데이터의 시작 바이트 위치 업데이트 (count * 2 bytes)
            currentByteIndex += item.count * 2

            // 5. 결과 리스트에 추가
            results.add(DecodedValue(item.name, item.type, rawValue, finalValue, item.unit))
        }

        return results
    }

    // List<DecodedValue>를 Map<String, Double>로 변환합니다.
    private fun convertToValueMap(decodedValues: List<DecodedValue>?): Map<String, Double> {
        if (decodedValues == null) return emptyMap()

        return decodedValues
            // 1. finalValue가 Number 타입인지 필터링
            .filter { it.finalValue is Number }
            // 2. associateTo 함수를 사용하여 Map을 생성
            .associate {
                // Map의 Key는 DecodedValue의 name (String)
                val key = it.name
                // Map의 Value는 finalValue를 Double로 변환한 값
                val value = (it.finalValue as Number).toDouble()

                // Pair(Key, Value) 반환
                key to value
            }
    }

    private fun mapToTotalData(
        totalData: TotalData,
        map2420: Map<String, Double>,
        map6000: Map<String, Double>,
        map8000: Map<String, Double>,
        map9000: Map<String, Double>
    ) {
        // Map에서 값을 가져올 때 getOrDefault를 사용하여 값이 없을 경우 0.0을 사용
        totalData.type = (map2420.getOrDefault("type", 0.0).toString())
        totalData.leakageCurrent = (map2420.getOrDefault("leakageCurrent", 0.0))
        totalData.current= (map2420.getOrDefault("current", 0.0))
        totalData.w = (map2420.getOrDefault("w", 0.0))
//        totalData.vaReactive = (map2420.getOrDefault("var", 0.0))
//        totalData.va = (map2420.getOrDefault("va", 0.0))
//        totalData.pfAverage = (map2420.getOrDefault("pf_average", 0.0))
//        totalData.currentUnbalance = (map2420.getOrDefault("current_unbalance", 0.0))
//        totalData.thdAverage = (map2420.getOrDefault("thd_average", 0.0))
//        totalData.demandI = (map2420.getOrDefault("demand_i_total", 0.0))
//        totalData.maxI = (map2420.getOrDefault("max_i_total", 0.0))
//        totalData.demandW = (map2420.getOrDefault("demand_w_total", 0.0))
//        totalData.maxW = (map2420.getOrDefault("max_w_total", 0.0))
//        totalData.wPrediction = (map2420.getOrDefault("prediction_w_total", 0.0))

        totalData.kWhSum = (map8000.getOrDefault("kWhSum", 0.0))
        totalData.kWhThisMonth = (map8000.getOrDefault("kWhThisMonth", 0.0))
        totalData.kWhLastMonth = (map8000.getOrDefault("kWhLastMonth", 0.0))
//        totalData.kVArhSum = (map8000.getOrDefault("kVArhSum", 0.0))
//        totalData.kVArhThisMonth = (map8000.getOrDefault("kVArhThisMonth", 0.0))
//        totalData.kVArhLastMonth = (map8000.getOrDefault("kVArhLastMonth", 0.0))
//        totalData.kVAhSum = (map8000.getOrDefault("kVAhSum", 0.0))
//        totalData.kVAhThisMonth = (map8000.getOrDefault("kVAhThisMonth", 0.0))
//        totalData.kVAhLastMonth = (map8000.getOrDefault("kVAhLastMonth", 0.0))
//
//        totalData.exportKWhSum = (map9000.getOrDefault("exportKWhSum", 0.0))
//        totalData.exportKVarhSum = (map9000.getOrDefault("exportKVarhSum", 0.0))
    }

    private fun mapToPhaseData(
        phaseData: PhaseData,
        map2420: Map<String, Double>,
        map6000: Map<String, Double>,
        phaseName: String
    ) {
        // DATA_MAP_2420 사용
        phaseData.v = (map2420.getOrDefault("v_$phaseName", 0.0))
        phaseData.i = (map2420.getOrDefault("i_$phaseName", 0.0))
        phaseData.w = (map2420.getOrDefault("w_$phaseName", 0.0))
        phaseData.vaReactive = (map2420.getOrDefault("var_$phaseName", 0.0))
        phaseData.va = (map2420.getOrDefault("va_$phaseName", 0.0))
        phaseData.voltUnbalance = (map2420.getOrDefault("volt_unbalance_$phaseName", 0.0))
        phaseData.currentUnbalance = (map2420.getOrDefault("current_unbalance_$phaseName", 0.0))
        phaseData.phase = (map2420.getOrDefault("phase_$phaseName", 0.0))
        phaseData.powerFactor = (map2420.getOrDefault("power_factor_$phaseName", 0.0))
        phaseData.powerTHD = (map2420.getOrDefault("power_thd_$phaseName", 0.0))
        phaseData.demandI = (map6000.getOrDefault("demand_i_$phaseName", 0.0))
        phaseData.maxI = (map6000.getOrDefault("max_i_$phaseName", 0.0))
        phaseData.demandW = (map6000.getOrDefault("demand_w_$phaseName", 0.0))
        phaseData.maxW = (map6000.getOrDefault("max_w_$phaseName", 0.0))
    }



}