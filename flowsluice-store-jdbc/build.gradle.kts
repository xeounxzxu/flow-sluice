description = "PolicyStore backed by a relational database through plain JDBC."

dependencies {
    api(project(":flowsluice-core"))

    testImplementation(libs.h2)
    testImplementation(libs.postgresql)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.junit)
    testRuntimeOnly(libs.slf4j.simple)
}
