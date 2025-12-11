package com.mpole.twinx_device.transport.tcp

data class TcpConfig(
    val host: String,
    val port: Int,
    val timeout: Long = 3000L,
    val retries: Int = 3,
)