package com.mpole.twinx_device.processor

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.mpole.twinx_device.DeviceMainProcessInitializer
import com.mpole.twinx_device.service.KafkaProducerService
import com.mpole.twinx_device.transport.`interface`.ReactiveClient
import com.mpole.twinx_device.transport.tcp.ReactiveTcpClient
import com.mpole.twinx_library.utils.JsonHelper
import kotlinx.coroutines.*
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.reactivestreams.Publisher
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.kotlin.core.publisher.toMono
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID

// TIC : Thermal Image Camera (열화상 카메라)
class EocTicProcessor(
    private val client: ReactiveTcpClient,
    private val kafkaProducerService: KafkaProducerService,
    private val pollIntervalMs: Long = 1000L,
    private val deviceList: List<HashMap<String, Any>>
) : DeviceMainProcessInitializer.Processor{
    private val log = LoggerFactory.getLogger(EocTicProcessor::class.java)
    // 코루틴 스코프 생성
    private val processorScope = CoroutineScope(Dispatchers.IO+ SupervisorJob())
    private var pollingJob: Job? = null
    private var lastRunTime: OffsetDateTime? = null
    private var buffer = mutableListOf<Byte>()

    // [START_ADDRESS; 4byte] [Header; 36 byte] [PDU; 256*192*2]
    val HEADER_START_PATTERN = byteArrayOf(-86, -69, -52, -35)
    val HEADER_SIZE = HEADER_START_PATTERN.size + 36 // 총 40 바이트
    val PAYLOAD_SIZE = 98304 // Width : 256 , height : 192, 픽셀 : 2byte
    val TOTAL_PACKET_SIZE = HEADER_SIZE + PAYLOAD_SIZE // 98344

    fun processRawData(byteList : List<Byte>) : ByteArray? {
        buffer.addAll(byteList)
        //println("buffer 안의 갯수 : ${buffer.size}")

        while (buffer.size >= TOTAL_PACKET_SIZE) {
            val tempArray = buffer.toByteArray() // 검색을 위해 Array 복사 발생 (최소화된 부분)
            val startIndex = tempArray.indexOf(HEADER_START_PATTERN)
            if (startIndex != -1) {
                // 2. 패턴이 발견되면, 메시지 경계를 확정하고 데이터를 추출
                //println("✨ 패턴 발견! 시작 인덱스: $startIndex")
                // 패턴 이전의 불필요한 데이터(프리앰블) 제거
                if (startIndex > 0) {
                    repeat(startIndex) { buffer.removeFirst() } // 포인터만 이동시켜서 앞에내용 삭제함
                    //buffer.subList(0, startIndex).clear() O(N) : 시간복잡도를 가짐 N : 남은 갯수
                }

                if (buffer.size >= TOTAL_PACKET_SIZE) {
                    //val header = buffer.subList(0, 40).toByteArray()
                    val header = ByteArray(HEADER_SIZE)
                    buffer.take(HEADER_SIZE).forEachIndexed { index, byte ->
                        header[index] = byte
                    }

                    //println("헤더 : ${header.toList()}")
                    buffer = ArrayDeque(buffer.drop(TOTAL_PACKET_SIZE))
                    //println("🗑️ 페이로드(${HEADER_SIZE} bytes) 포함 전체 패킷(${TOTAL_PACKET_SIZE} bytes) 제거 완료.")
                    //println("남은 버퍼 크기: ${buffer.size}")
                    return header
                }
            }else {
                // 패턴이 없으면 빠져나온다.
                break;
            }
        }
        return null
    }

    override fun startProcessing(): Job? {
        pollingJob = processorScope.launch {
            val initialDelayMs: Long = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)

            val deviceId = deviceList[0].get("id") as Int

            client.readReceivedData()
                .delaySubscription(Duration.ofMillis(initialDelayMs))
                .buffer(Duration.ofMillis(pollIntervalMs)) // ⬅️ Flux<List<ByteArray>>
                // 1. Mono<List<Byte>>로 모으기 (이전 답변에서 도출된 최적의 평탄화)
                .flatMap { bufferedList: List<ByteArray> ->
                    Flux.fromIterable(bufferedList)
                        .map { it.toList() } // ByteArray -> List<Byte>
                        .collectList()        // List<List<Byte>>
                        .map { it.flatten() } // List<Byte> (전체 바이트)
                } // ⬅️ Flux<List<Byte>> (1초 동안 모인 모든 바이트)

                // 2. processRawData를 사용하여 패킷을 분리하고 처리합니다.
                // handle 연산자는 0개 또는 1개의 값을 반환할 수 있어 ByteArray?를 처리하기에 적합합니다.
                .handle<ByteArray> { byteList, sink ->
                    val packet = processRawData(byteList)
                    if (packet != null) {
                        sink.next(packet) // 완전한 패킷이 있으면 스트림에 방출
                    }
                } // ⬅️ Flux<ByteArray> (완전한 패킷만 흐르는 스트림)

                // 3. 최종 소비 (여기서 로그가 찍힙니다)
                .asFlow().collect { completePacket ->
                    // completePacket은 이제 완전한 헤더(ByteArray)입니다.
                    val currentTime = checkTimeInterval()
                    //println("✨ ${completePacket.toList()}")
                    val buffer = ByteBuffer.wrap(completePacket)
                    buffer.order(ByteOrder.LITTLE_ENDIAN)

                    val headerStartCode = buffer.get(ByteArray(4))
                    val headerSize = buffer.getShort()
                    val version = buffer.getShort()
                    val width = buffer.getShort()
                    val height = buffer.getShort()
                    val fps = buffer.get()
                    val bpp = buffer.get()
                    val seq_no = buffer.getShort()
                    val max_temp = buffer.getInt() /100f - 273.15;
                    val max_row = buffer.getShort()  // 2 byte 씩 자름
                    val max_col = buffer.getShort()  // 2 byte 씩 자름
                    val min_temp = buffer.getInt()  /100f - 273.15;
                    val min_row = buffer.getShort()  // 2 byte 씩 자름
                    val min_col = buffer.getShort()  // 2 byte 씩 자름
                    val reserved1 = buffer.getInt();
                    val reserved2 = buffer.getInt();

                    val root: ObjectNode = JsonHelper.getIstance().createObjectNode()
                    root.put("id", UUID.randomUUID().toString())
                    root.put("device_id", deviceId)
                    root.put("type", "eoc")

                    val value: ObjectNode = JsonHelper.getIstance().createObjectNode()
                    value.put("max_temp", max_temp)
                        .put("min_temp", min_temp)
                        .put("max_row", max_row)
                        .put("min_row", min_row)
                        .put("max_col", max_col)
                        .put("min_col", min_col)
                        .put("min_row", min_row)
                        .put("width", width)
                        .put("height", height)

                    root.set<JsonNode?>("value", value)
                    root.put("ins_time", currentTime.toString())

                    log.debug("데이터: {}", JsonHelper.toJson(root).substring(0,20))
                    kafkaProducerService.publishMessage("sensor","eoc", JsonHelper.toJson(root))
                }
        }
        return pollingJob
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

    override fun getClient(): ReactiveClient? {
        return this.client
    }

    fun checkTimeInterval() : OffsetDateTime {
        val currentTime = OffsetDateTime.now()
        lastRunTime?.let { previousTime ->
            log.debug("${this::class.simpleName} 폴링 간격: {} ms", Duration.between(previousTime, currentTime).toMillis() )
        }
        // 2. 🌟 lastRunTime을 현재 시간으로 업데이트합니다.
        lastRunTime = currentTime
        return currentTime
    }

    fun ByteArray.indexOf(other: ByteArray, startIndex: Int = 0): Int {
        if (other.isEmpty() || startIndex < 0 || startIndex >= this.size) {
            return -1
        }

        // 주 배열을 순회합니다. (순회 범위는 패턴의 크기만큼 여유를 둬야 함)
        for (i in startIndex..(this.size - other.size)) {
            var match = true

            // 패턴의 각 바이트와 일치하는지 확인합니다.
            for (j in other.indices) {
                if (this[i + j] != other[j]) {
                    match = false
                    break // 일치하지 않으면 다음 i로 넘어감
                }
            }

            if (match) {
                return i // 일치하는 패턴 발견
            }
        }

        return -1 // 패턴을 찾지 못함
    }


}