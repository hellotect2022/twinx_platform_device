package com.mpole.twinx_device.transport.modbus.client

import com.mpole.twinx_device.transport.`interface`.ReactiveClient
import com.mpole.twinx_device.transport.modbus.codec.ModbusFrameCodec
import com.mpole.twinx_device.transport.modbus.codec.ModbusRtuCodec
import com.mpole.twinx_device.transport.modbus.codec.ModbusTcpCodec
import com.mpole.twinx_device.transport.modbus.config.ModbusConfig
import com.mpole.twinx_device.transport.modbus.type.ModbusFunction
import com.mpole.twinx_device.transport.modbus.type.ModbusProtocol
import io.netty.bootstrap.Bootstrap
import io.netty.buffer.ByteBuf
import io.netty.channel.*
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioSocketChannel
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import reactor.core.publisher.Mono
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

class ReactiveModbusClient(private val config: ModbusConfig) : ReactiveClient{

    // 💡 변경: CPU 코어 수를 명시적으로 전달합니다.
    private val eventLoopGroup = NioEventLoopGroup()
    private var nettyChannel: Channel? = null  // Netty Channel로 명확히

    private val transactionId = AtomicInteger(0)
//    private val pendingRequests = ConcurrentHashMap<Int, Sinks.One<ModbusResponse>>()
    private val pendingRequests = ConcurrentHashMap<Int, CompletableDeferred<ModbusResponse>>()
    private val modbusRequestMutex = Mutex()
    private val clientScope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    // 코덱설정
    private val codec: ModbusFrameCodec = when (config.protocol) {
        ModbusProtocol.TCP -> ModbusTcpCodec()
        ModbusProtocol.RTU_OVER_TCP -> ModbusRtuCodec()
    }

    fun getNettyChannel() : Channel? {
        return nettyChannel;
    }

    suspend fun readInputRegisters(address: Int, quantity: Int, slaveId: Int = config.defaultSlaveId): ModbusResponse {
        val request = ModbusRequest(slaveId = slaveId, function = ModbusFunction.READ_INPUT_REGISTERS, address = address, quantity = quantity)
        return sendRequest(request)
    }

    suspend fun readHoldingRegisters(address: Int, quantity: Int, slaveId: Int = config.defaultSlaveId): ModbusResponse {
        val request = ModbusRequest(slaveId = slaveId, function = ModbusFunction.READ_HOLDING_REGISTERS, address = address, quantity = quantity)
        return sendRequest(request)
    }

    suspend fun readInputStatus(address: Int, quantity: Int, slaveId: Int = config.defaultSlaveId) : ModbusResponse {
        val request = ModbusRequest(slaveId = slaveId, function = ModbusFunction.READ_DISCRETE_INPUTS, address =address ,quantity=quantity)
        return sendRequest(request)
    }

    suspend fun writeSingleCoil(address: Int, on: Boolean, slaveId: Int = config.defaultSlaveId) : ModbusResponse {
        val quantity = when (on) {
            true -> 0xFF00
            false -> 0 // 65280
        }
        val request = ModbusRequest(slaveId = slaveId, function = ModbusFunction.WRITE_SINGLE_COIL, address =address ,quantity=quantity)
        return sendRequest(request)
    }

    override fun connect(): Mono<Void> {
        return Mono.create { sink ->
            val bootstrap = Bootstrap() // 클라이언트 소켓을 구성하는 Netty 객체
            bootstrap
                .group(eventLoopGroup)
                .channel(NioSocketChannel::class.java)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, config.timeout.toInt())
                .handler(object : ChannelInitializer<SocketChannel>() {  // 전체 패키지명
                    override fun initChannel(ch: SocketChannel) {
                        ch.pipeline()
                            //.addLast(ReadTimeoutHandler(config.timeout, TimeUnit.MILLISECONDS))
                            .addLast(ModbusClientHandler())
                    }
                })

            // Netty 의 client 연결시도
            // future 가 비동기적으로 시작됨 . 이 시점에는 아직 연결 성공 여부가 결정되지 않음
            val future = bootstrap.connect(config.host, config.port)

            // Netty 의 연결 작없이 완료 되었을때 실행될 콜백 리스너 를 등록
            future.addListener { f ->
                if (f.isSuccess) {
                    nettyChannel = future.channel()
                    sink.success(null)
                } else {
                    sink.error(f.cause())
                }
            }
        }
    }

    private suspend fun sendRequest(request: ModbusRequest): ModbusResponse {
        return modbusRequestMutex.withLock {
            val responseDeferred = CompletableDeferred<ModbusResponse>()

            // RTU일 경우 SlaveId를 키로 사용
            val txId = if (config.protocol == ModbusProtocol.TCP) {
                transactionId.incrementAndGet() and 0xFFFF
            } else if (config.protocol === ModbusProtocol.RTU_OVER_TCP){
                request.slaveId
            } else {
                request.slaveId
            }

            pendingRequests[txId] = responseDeferred

            try {
                val channel = nettyChannel ?: throw IllegalStateException("Not connected")
                val frame = codec.encode(request, txId)
                val buffer = channel.alloc().buffer(frame.size).writeBytes(frame)

                // Netty Write & Flush
                channel.writeAndFlush(buffer).addListener { future ->
                    if (!future.isSuccess) {
                        responseDeferred.completeExceptionally(future.cause())
                    }
                }

                // 타임아웃 적용하여 응답 대기 (suspend point)
                withTimeout(config.timeout) {
                    responseDeferred.await()
                }
            } catch (e: Exception) {
                println("통신 에러: ${e.message}")
                ModbusResponse(slaveId = request.slaveId, isError = true)
            } finally {
                pendingRequests.remove(txId)
            }

        }
    }

//    private fun sendRequest(request: ModbusRequest): Mono<ModbusResponse> {
//
//        // 1. Mono.defer: 요청이 Subscribe() 때마다 로직이 실행되도록 합니다.
//        // 객체는 반환하지만 통신작업은 안함
//        return Mono.defer {
//            // clientScope.future 은 내부의 suspend 함수를 실행하고 , 그 결과 값을 담는 CompletableFuture 객체를 즉시 반환
//            // Mono.fromFuture 은 해당 Futureable 객체를 받음
//            Mono.fromFuture(clientScope.future {
//                    // 3. mutex 순차적 실행을 보장
//                    // mutex free: 락이 잠겨있지 않으면, 코루틴이 즉시 락을 획득
//                    // mutex locked : 다른 요청이 이미 락을 잡고 있으면 suspend 된채로 대기
//                    modbusRequestMutex.withLock {
//                        doSendRequest(request)
//                            .timeout(Duration.ofMillis(config.timeout))
//                            .onErrorReturn(ModbusResponse(slaveId = request.slaveId, isError = true))
//                            .awaitSingle() // Mono 객체를  suspending 함수로 변환
//                    }
//                }
//            )
//        }
//    }


//    private fun doSendRequest(request: ModbusRequest): Mono<ModbusResponse> {
//        //return Mono.create { sink ->
//        return Mono.defer {
//            val currentChannel = nettyChannel
//            if (currentChannel == null || !currentChannel.isActive) {
////                sink.error(IllegalStateException("Modbus client not connected"))
////                return@create
//                return@defer Mono.error(IllegalStateException("Modbus client not connected"))
//            }
//
//            //val txId = transactionId.incrementAndGet() and 0xFFFF
//            val txId = request.slaveId
//            // Sinks.one Reactor의 API, 단 하나의 값을 비동기적으로 발행
//            // 내부 발생자 Publisher
//            // 응답이 도착하면 응답 객체에 담아서 sink.tryEmitValue(respone) 를 통해 값을 방출한다.
//            val responseSink = Sinks.one<ModbusResponse>()
//            // 서버로 보냈으나 아직 응답을 받지 못한 요청들
//            pendingRequests[txId] = responseSink
//
//            var buffer: ByteBuf? = null
//            try {
//                val frame = codec.encode(request, txId)
//
//                // 1. channel 에서 할당자를 가져온다.
//                val allocator = currentChannel.alloc()
//                // 2. 풀링된 버퍼를 할당하고 Modbus 프레임을 복사한다.
//                buffer = allocator.buffer(frame.size).writeBytes(frame)
//
//                currentChannel.writeAndFlush(buffer).addListener { future ->
//                    if (!future.isSuccess) {
//                        pendingRequests.remove(txId)
//                        //sink.error(future.cause())
//                        responseSink.tryEmitError(future.cause())
//                    }
//                }
//
//                // 응답 대기
//                // modbus client handler 가 전달해준 Sink.one<ModbusResponse> emit 값을 subscribe 로 구독한다.
//                // 그리고 해당 값을 Mono의 sink 값으로 전달한다.
//                responseSink.asMono()
////                    .timeout(Duration.ofMillis(config.timeout))
////                    .onErrorResume { error->
////                        println("Modbus 통신 에러 발생: ${error}")
////                        Mono.just(ModbusResponse(slaveId = request.slaveId, isError = true))
////                    }
//                    .doOnError {error->
//                        nettyChannel?.pipeline()?.get(ModbusClientHandler::class.java)?.clearBuffer()
//                        println("Modbus 통신 에러 발생 (버퍼 비움): ${error.message}")
//                    }
//                    .doFinally {
//                        pendingRequests.remove(txId)
//                    }
////                    .subscribe(
////                        { response -> sink.success(response) },
//////                        { error ->
//////                            pendingRequests.remove(txId)
//////                            println("Modbus 통신 에러 발생: ${error.message}")
//////                            sink.success(ModbusResponse(isError = true))
//////                            //sink.error(error)
//////                        }
////                    )
//
//            } catch (e: Exception) {
//                println("Modbus 통신 에러 발생: ${e}")
//                pendingRequests.remove(txId)
//                //sink.error(e)
//                Mono.error(e)
//            }
//        }
//    }

    override fun disconnect(): Mono<Void> {
        return Mono.create { sink ->
            clientScope.cancel()
            nettyChannel?.close()?.addListener {
                eventLoopGroup.shutdownGracefully()
                sink.success()
            } ?: sink.success()
        }
    }

    inner class ModbusClientHandler : SimpleChannelInboundHandler<ByteBuf>() {
        private val buffer = mutableListOf<Byte>()

        // 💡 버퍼를 강제로 비우는 함수 추가
        fun clearBuffer() {
            println(buffer)
            buffer.clear()
            println("핸들러 내부 통신 버퍼가 초기화되었습니다.")
        }

        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteBuf) {
            // 데이터 수신
            val bytes = ByteArray(msg.readableBytes())
            msg.readBytes(bytes)
            buffer.addAll(bytes.toList())


            try {
                // 프로토콜에 따라 프레임 완성 여부 확인
                val frameComplete = when (config.protocol) {
                    ModbusProtocol.TCP -> buffer.size >= 9 &&
                            buffer.size >= (((buffer[4].toInt() and 0xFF) shl 8) or (buffer[5].toInt() and 0xFF)) + 6
                    ModbusProtocol.RTU_OVER_TCP -> buffer.size >= 5 &&
                            buffer.size >= (buffer[2].toInt() and 0xFF) + 5
                }

                //println("response:buffer $buffer")
                if (frameComplete) {
                    val response = codec.decode(buffer.toByteArray())

                    // Transaction ID는 TCP만 사용
                    val txId = if (config.protocol == ModbusProtocol.TCP) {
                        ((buffer[0].toInt() and 0xFF) shl 8) or (buffer[1].toInt() and 0xFF)
                    } else {
                        buffer[0].toInt() and 0xFF
                        //transactionId.get()
                    }

                    val sink = pendingRequests.remove(txId)
                    if (sink != null) {
                        //sink.emitValue(response, Sinks.EmitFailureHandler.FAIL_FAST)
                        sink.complete(response)
                    } else {
                        println("매칭되는 요청을 찾을 수 없음: ID $txId (현재 대기중: ${pendingRequests.keys})")
                    }
                    buffer.clear()
                }
            } catch (e: Exception) {
                buffer.clear()
                // 에러 처리
            }
        }

        override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
            cause.printStackTrace()
            ctx.close()
        }
    }
}