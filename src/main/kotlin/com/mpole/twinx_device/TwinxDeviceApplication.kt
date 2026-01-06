package com.mpole.twinx_device

import jakarta.annotation.PostConstruct
import org.springframework.boot.WebApplicationType
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.web.reactive.ReactiveWebServerFactoryAutoConfiguration
import org.springframework.boot.autoconfigure.web.reactive.WebFluxAutoConfiguration
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.runApplication
import java.util.TimeZone

@SpringBootApplication
class TwinxDeviceApplication {
	@PostConstruct
	fun started() {
		// ✅ 앱 전체의 기본 타임존을 서울로 고정
		TimeZone.setDefault(TimeZone.getTimeZone("Asia/Seoul"))
		println("현재 타임존: ${TimeZone.getDefault().id}")
	}
}



fun main(args: Array<String>) {
	//runApplication<TwinxDeviceApplication>(*args)
	SpringApplicationBuilder(TwinxDeviceApplication::class.java)
		.web(WebApplicationType.NONE)
		.run(*args)
}
