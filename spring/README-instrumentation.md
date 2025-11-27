# Spring Boot Instrumentation Guide

To collect real metrics and traces for the predictive model, instrument your Spring Boot microservices as follows.

## 1. Dependencies (pom.xml)

Add Micrometer Prometheus registry and Actuator:

```xml
<dependency>
  <groupId>io.micrometer</groupId>
  <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

## 2. Configuration (application.yml)

Expose Prometheus metrics endpoint:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: "health,info,prometheus,metrics"
```

## 3. Tracing (OpenTelemetry)

Use the OpenTelemetry Java Agent to auto-instrument your application for distributed tracing.

1. Download `opentelemetry-javaagent.jar`.
2. Run your application with the agent:

```bash
java -javaagent:path/to/opentelemetry-javaagent.jar \
     -OTEL_TRACES_EXPORTER=jaeger \
     -OTEL_EXPORTER_JAEGER_ENDPOINT=http://localhost:14250 \
     -jar your-app.jar
```

## 4. Logging (Logback)

Include traceId and spanId in your logs for correlation:

**logback-spring.xml**:
```xml
<configuration>
    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg trace=%X{traceId} span=%X{spanId}%n</pattern>
        </encoder>
    </appender>
    <root level="INFO">
        <appender-ref ref="CONSOLE" />
    </root>
</configuration>
```
