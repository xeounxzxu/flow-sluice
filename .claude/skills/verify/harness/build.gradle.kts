plugins {
    application
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(platform("org.springframework.boot:spring-boot-dependencies:3.5.7"))
    implementation("io.github.xeounxzxu.flowsluice:flowsluice-spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.kafka:spring-kafka")
    // Embedded KRaft broker, so no Kafka install or Docker is needed.
    implementation("org.springframework.kafka:spring-kafka-test")
    implementation("com.h2database:h2")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 17
}

application {
    mainClass = "verify.Harness"
}
