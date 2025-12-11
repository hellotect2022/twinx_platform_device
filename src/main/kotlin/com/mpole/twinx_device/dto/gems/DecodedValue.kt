package com.mpole.twinx_device.dto.gems

data class DecodedValue(
    val name : String,
    val type : String,
    val rawValue: Any?,
    val finalValue: Any,
    val unit : String
)