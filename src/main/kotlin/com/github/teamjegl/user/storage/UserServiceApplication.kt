package com.github.teamjegl.user.storage

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication(proxyBeanMethods = false, scanBasePackages = ["com.github.teamjegl.user"])
class UserServiceApplication

@Suppress("SpreadOperator") // Spring Boot exposes a vararg launcher.
fun main(args: Array<String>) {
    runApplication<UserServiceApplication>(*args)
}
