package com.mpole.twinx_device.transport.`interface`

import reactor.core.publisher.Mono

interface ReactiveClient {
    fun connect(): Mono<Void>
    fun disconnect(): Mono<Void>
}