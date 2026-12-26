import com.vanniktech.maven.publish.MavenPublishBaseExtension

plugins {
    alias(libs.plugins.maven.publish) apply false
    alias(libs.plugins.kotlin.jvm) apply false
}

// Shared setup for every published library module. Each module's build.gradle.kts lists only its dependencies.
configure(subprojects.filter { it.name.startsWith("flowsluice-") }) {
    apply(plugin = "java-library")
    apply(plugin = "com.vanniktech.maven.publish")

    group = rootProject.group
    version = rootProject.version

    repositories {
        mavenCentral()
    }

    val libs = rootProject.extensions.getByType<VersionCatalogsExtension>().named("libs")

    tasks.withType<JavaCompile>().configureEach {
        options.release = 17
        options.encoding = "UTF-8"
        options.compilerArgs.add("-parameters")
    }

    tasks.withType<Javadoc>().configureEach {
        (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:none", "-quiet")
    }

    dependencies {
        val bom = platform(libs.findLibrary("spring-boot-bom").get())
        "api"(bom)
        "annotationProcessor"(bom)
        "testImplementation"(platform(libs.findLibrary("testcontainers-bom").get()))
        "testImplementation"(libs.findLibrary("junit-jupiter").get())
        "testImplementation"(libs.findLibrary("assertj").get())
        "testRuntimeOnly"(libs.findLibrary("junit-launcher").get())
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging {
            events("failed", "skipped")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
    }

    // Maven Central: sources and javadoc jars, signatures, and the POM fields Central requires.
    // Credentials and the signing key come from ORG_GRADLE_PROJECT_* environment variables in the
    // release workflow (.github/workflows/release.yml).
    configure<MavenPublishBaseExtension> {
        publishToMavenCentral(automaticRelease = true)
        if (providers.gradleProperty("signingInMemoryKey").isPresent) {
            signAllPublications()
        }
        pom {
            name = project.name
            description = provider { project.description }
            url = "https://github.com/xeounxzxu/flow-sluice"
            inceptionYear = "2026"
            licenses {
                license {
                    name = "Apache License, Version 2.0"
                    url = "https://www.apache.org/licenses/LICENSE-2.0.txt"
                    distribution = "repo"
                }
            }
            developers {
                developer {
                    id = "xeounxzxu"
                    name = "xeounxzxu"
                    url = "https://github.com/xeounxzxu"
                }
            }
            scm {
                url = "https://github.com/xeounxzxu/flow-sluice"
                connection = "scm:git:https://github.com/xeounxzxu/flow-sluice.git"
                developerConnection = "scm:git:ssh://git@github.com/xeounxzxu/flow-sluice.git"
            }
        }
    }
}
