description = "Auto-configures FlowSluice for Spring Kafka listeners from application properties."

dependencies {
    api(project(":flowsluice-kafka"))
    api(project(":flowsluice-store-jdbc"))
    api(libs.spring.boot.autoconfigure)
    annotationProcessor(libs.spring.boot.configuration.processor)

    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.boot.starter.jdbc)
    testImplementation(libs.spring.kafka.test)
    testImplementation(libs.h2)
}
