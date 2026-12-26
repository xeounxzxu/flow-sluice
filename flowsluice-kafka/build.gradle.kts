description = "ConsumerAdapter for Spring Kafka listener containers."

dependencies {
    api(project(":flowsluice-core"))
    api(libs.spring.kafka)
}
