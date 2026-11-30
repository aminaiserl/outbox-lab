package com.example.outboxlab.architecture

import com.tngtech.archunit.core.importer.ImportOption
import com.tngtech.archunit.junit.AnalyzeClasses
import com.tngtech.archunit.junit.ArchTest
import com.tngtech.archunit.lang.ArchRule
import com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes
import com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses

/** Enforces the dependency rule of ADR-0002: domain ← application ← adapter. */
@AnalyzeClasses(packages = ["com.example.outboxlab"], importOptions = [ImportOption.DoNotIncludeTests::class])
class ArchitectureTest {

    @ArchTest
    val `domain is pure Kotlin`: ArchRule =
        classes().that().resideInAPackage("..domain..")
            .should().onlyDependOnClassesThat()
            .resideInAnyPackage("..domain..", "java..", "kotlin..", "org.jetbrains.annotations..")

    @ArchTest
    val `application does not depend on adapters`: ArchRule =
        noClasses().that().resideInAPackage("..application..")
            .should().dependOnClassesThat().resideInAnyPackage("..adapter..", "..consumer..")

    @ArchTest
    val `application does not touch JDBC or the queue implementation`: ArchRule =
        noClasses().that().resideInAPackage("..application..")
            .should().dependOnClassesThat()
            .resideInAnyPackage("java.sql..", "javax.sql..", "org.springframework.jdbc..")

    /** The consumer is a measurement instrument; the system under test must not know it exists. */
    @ArchTest
    val `nothing depends on the verifying consumer`: ArchRule =
        noClasses().that().resideOutsideOfPackage("..consumer..")
            .should().dependOnClassesThat().resideInAPackage("..consumer..")

    /** Crash points are lab instrumentation for adapters; the core must not know they exist. */
    @ArchTest
    val `domain and application do not depend on fault injection`: ArchRule =
        noClasses().that().resideInAnyPackage("..domain..", "..application..")
            .should().dependOnClassesThat().resideInAPackage("..faults..")

    @ArchTest
    val `adapters do not depend on each other across directions`: ArchRule =
        noClasses().that().resideInAPackage("..adapter.out..")
            .should().dependOnClassesThat().resideInAPackage("..adapter.in..")
            .allowEmptyShould(true)
}
