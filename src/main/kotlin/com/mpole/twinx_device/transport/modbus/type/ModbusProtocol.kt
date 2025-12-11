package com.mpole.twinx_device.transport.modbus.type

enum class ModbusProtocol {
    TCP,        // Modbus TCP (MBAP 헤더 사용)
    RTU_OVER_TCP         // Modbus RTU over TCP (CRC 사용, Sollae Transparent)
}