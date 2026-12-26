import org.jetbrains.kotlin.gradle.dsl.JvmTarget

// Not published. Compiles and runs Kotlin code against the public API, so a Java change that
// makes FlowSluice awkward or null-unsafe from Kotlin fails the build.
plugins {
    alias(libs.plugins.kotlin.jvm)
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(project(":flowsluice-core"))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

kotlin {
    compilerOptions {
        jvmTarget = JvmTarget.JVM_17
        // Treat JSpecify annotations as errors, and any warning (such as a needless ?.) as an error.
        freeCompilerArgs.add("-Xjspecify-annotations=strict")
        allWarningsAsErrors = true
    }
}

java {
    targetCompatibility = JavaVersion.VERSION_17
}

tasks.test {
    useJUnitPlatform()
}
