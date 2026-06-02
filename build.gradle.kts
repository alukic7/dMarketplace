plugins {
    id("java")
    id("application")
}

group = "org.example.system"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

application {
    mainClass.set("Main")
}

tasks.test {
    useJUnitPlatform()
}
