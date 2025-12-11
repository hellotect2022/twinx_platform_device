package com.mpole.twinx_device.transport.tcp

import com.mpole.twinx_device.transport.`interface`.ReactiveClient
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse
import io.netty.bootstrap.Bootstrap
import io.netty.buffer.ByteBuf
import io.netty.channel.*
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioSocketChannel
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

class ReactiveTcpClient(private val config: TcpConfig) : ReactiveClient{

    // 💡 변경: CPU 코어 수를 명시적으로 전달합니다.
    private val eventLoopGroup = NioEventLoopGroup()
    private var nettyChannel: Channel? = null  // Netty Channel로 명확히

    private val transactionId = AtomicInteger(0)
    //private val pendingRequests = ConcurrentHashMap<Int, Sinks.One<ModbusResponse>>()
    private val responseSink = Sinks.many().unicast().onBackpressureBuffer<ByteArray>()

    override fun connect(): Mono<Void> {
        return Mono.create { sink ->
            val bootstrap = Bootstrap() // 클라이언트 소켓을 구성하는 Netty 객체
            bootstrap
                .group(eventLoopGroup)
                .channel(NioSocketChannel::class.java)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, config.timeout.toInt())
                .option(ChannelOption.RCVBUF_ALLOCATOR,
                    //AdaptiveRecvByteBufAllocator(64,1024,TOTAL_PACKET_SIZE)
                    AdaptiveRecvByteBufAllocator(TOTAL_PACKET_SIZE,TOTAL_PACKET_SIZE,TOTAL_PACKET_SIZE)
                )
                .handler(object : ChannelInitializer<SocketChannel>() {  // 전체 패키지명
                    override fun initChannel(ch: SocketChannel) {
                        ch.pipeline()
                            //.addLast(ReadTimeoutHandler(config.timeout, TimeUnit.MILLISECONDS))
                            .addLast(TcpClientHandler())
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

    override fun disconnect(): Mono<Void> {
        return Mono.create { sink ->
            nettyChannel?.close()?.addListener {
                eventLoopGroup.shutdownGracefully()
                sink.success()
            } ?: sink.success()
        }
    }

    fun readReceivedData() : Flux<ByteArray> {
        return responseSink.asFlux()
            //.next() // Flux 에서 발행된 항목들을 Mono 로 변환
            .timeout(Duration.ofMillis(config.timeout))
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
    val PATTERN = byteArrayOf(-86, -69, -52, -35)
    val PATTERN_SIZE = PATTERN.size
    val HEADER_SIZE = 40
    val PAYLOAD_SIZE = 98304
    val TOTAL_PACKET_SIZE = HEADER_SIZE + PAYLOAD_SIZE // 98344

    inner class TcpClientHandler : SimpleChannelInboundHandler<ByteBuf>() {
        private var buffer = mutableListOf<Byte>()



        override fun channelRead0(ctx: ChannelHandlerContext, msg: ByteBuf) {
            val byteBuf = msg
            if (byteBuf.readableBytes() > 0) {
                val bytes = ByteArray(byteBuf.readableBytes())
                byteBuf.readBytes(bytes)
                responseSink.emitNext(bytes, Sinks.EmitFailureHandler.FAIL_FAST)
            }
        }

        override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
            cause.printStackTrace()
            ctx.close()
        }
    }
}