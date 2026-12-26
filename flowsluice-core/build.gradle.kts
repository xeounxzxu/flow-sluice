description = "Broker-independent policy model, store and adapter SPIs, and the reconciler."

dependencies {
    api(libs.slf4j.api)
    // Nullness annotations; Kotlin reads them, so they are part of the API.
    api(libs.jspecify)
}
