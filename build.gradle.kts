plugins {
    id("java")
    id("com.google.protobuf") version ("0.9.4")
    id("jacoco")
    id("application")
    id("com.gradleup.shadow") version "9.6.1"
    id("com.diffplug.spotless") version "8.12.0"
}

group = "com.github.lukaszbudnik"
version = providers.gradleProperty("version").orNull?.takeIf { it.isNotBlank() } ?: "1.0-SNAPSHOT"

application {
    mainClass.set("com.github.lukaszbudnik.roxdb.application.Application")
}

repositories {
    mavenCentral()
}

val mockitoAgent = configurations.create("mockitoAgent")

val os = System.getProperty("os.name").lowercase()
val classifier = providers.gradleProperty("rocksdbClassifier").orNull?.takeIf { it.isNotBlank() } ?: when {
    os.contains("mac") -> "osx"
    os.contains("win") -> "win64"
    else -> "linux64"
}

println("Detected OS: $os, RocksDB classifier: $classifier")

dependencies {
    implementation(libs.rocksdb.map { "${it.group}:${it.name}:${it.version}:${classifier}" })
    implementation(libs.kryo)
    implementation(libs.commons.io)

    implementation(libs.protobuf.java)
    implementation(libs.protobuf.java.util)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.services)
    implementation(libs.grpc.stub)
    implementation(libs.grpc.netty.shaded)
    implementation(libs.javax.annotation)

    implementation(libs.slf4j.api)
    implementation(libs.logback.classic)

    implementation(libs.bundles.opentelemetry)
    implementation(libs.jackson.dataformat.yaml)
    implementation(libs.evalex)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.mockito.junit)
    testImplementation(libs.bouncycastle.bcprov)
    testImplementation(libs.opentelemetry.sdk.testing)

    mockitoAgent(libs.mockito.core) { isTransitive = false }
}


java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

spotless {
    java {
        target("src/**/*.java")
        googleJavaFormat()
    }
}

protobuf {
    protoc {
        artifact = libs.protobuf.protoc.map { "${it.group}:${it.name}:${it.version}" }.get()
    }
    plugins {
        create("grpc") {
            artifact = libs.grpc.gen.map { "${it.group}:${it.name}:${it.version}" }.get()
        }
    }
    generateProtoTasks {
        all().forEach {
            it.plugins {
                create("grpc")
            }
        }
    }
}

sourceSets {
    main {
        java {
            srcDirs("build/generated/source/proto/main/java")
            srcDirs("build/generated/source/proto/main/grpc")
        }
    }
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("-javaagent:${mockitoAgent.asPath}")
}

tasks.test {
    finalizedBy(tasks.jacocoTestReport)
}

tasks.jacocoTestReport {

    reports {
        xml.required.set(true)
    }

    dependsOn(tasks.test)

    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) {
                exclude(
                    "com/github/lukaszbudnik/roxdb/v1/**"
                )
            }
        })
    )
}

