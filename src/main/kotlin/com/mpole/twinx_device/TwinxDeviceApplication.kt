package com.mpole.twinx_device

import org.springframework.boot.WebApplicationType
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.web.reactive.ReactiveWebServerFactoryAutoConfiguration
import org.springframework.boot.autoconfigure.web.reactive.WebFluxAutoConfiguration
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.runApplication

@SpringBootApplication
class TwinxDeviceApplication

fun main(args: Array<String>) {
	//runApplication<TwinxDeviceApplication>(*args)
	SpringApplicationBuilder(TwinxDeviceApplication::class.java)
		.web(WebApplicationType.NONE)
		.run(*args)
}
