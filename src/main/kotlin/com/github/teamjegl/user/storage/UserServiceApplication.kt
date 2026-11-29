package com.github.teamjegl.user.storage

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication(proxyBeanMethods = false)
class UserServiceApplication

@Suppress("SpreadOperator") // Spring Boot exposes a vararg launcher.
fun main(args: Array<String>) {
    runApplication<UserServiceApplication>(*args)
}
