@echo off
setlocal
set JAR=%~dp0target\simple-zenoh-java-router-1.0-SNAPSHOT.jar
if not exist "%JAR%" (
    echo Building simple-zenoh-java-router...
    pushd "%~dp0"
    call mvn -q package -DskipTests
    if errorlevel 1 (
        popd
        exit /b 1
    )
    popd
)
java -jar "%JAR%" %*
