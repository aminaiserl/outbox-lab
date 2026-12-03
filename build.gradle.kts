plugins {
    kotlin("jvm") version "2.3.21"
    kotlin("plugin.spring") version "2.3.21"
    id("org.springframework.boot") version "4.1.2"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "com.example"
version = "0.0.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    // Plain JDBC, deliberately no JPA — see docs/adr/0002-hexagonal-architecture.md
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.springframework.boot:spring-boot-starter-jackson")   // outbox payloads
    implementation("org.springframework.boot:spring-boot-starter-actuator")  // Micrometer + Hikari pool metrics (Phase 6)
    implementation("org.flywaydb:flyway-database-postgresql")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation("org.postgresql:postgresql")   // PGConnection for the LISTEN doorbell (Phase 7)

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
    testImplementation("com.tngtech.archunit:archunit-junit5:1.5.1")
    testImplementation("org.awaitility:awaitility")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    compilerOptions {
        // Spring-recommended: annotations on constructor params also apply to the backing field.
        freeCompilerArgs.add("-Xannotation-default-target=param-property")
    }
}

tasks.test {
    // The experiment matrix measures rather than verifies, and takes minutes: run it on demand.
    useJUnitPlatform { excludeTags("experiment") }
}

val experiment by tasks.registering(Test::class) {
    description = "Runs the Phase 6 experiment matrix (docs/findings.md). Results go to build/experiments/."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("experiment") }
    systemProperty("experiments.out", layout.buildDirectory.dir("experiments").get().asFile.absolutePath)
    outputs.upToDateWhen { false }
    maxHeapSize = "1g"
    testLogging { events("passed", "failed"); showStandardStreams = true }
}
