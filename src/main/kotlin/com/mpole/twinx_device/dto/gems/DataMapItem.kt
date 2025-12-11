package com.mpole.twinx_device.dto.gems

data class DataMapItem(
    val name: String,
    val description: String,
    val type: String,
    val scale: Int,
    val count: Int,
    val unit: String
)