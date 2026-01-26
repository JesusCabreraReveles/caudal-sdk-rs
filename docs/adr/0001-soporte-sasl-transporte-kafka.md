# ADR 1: Soporte SASL para el transporte Kafka

**Fecha**: 2026-01-24
**Estado**: Aceptado

## Contexto

El transporte Kafka original (`KafkaTransport`) solo admitía conexiones `PLAINTEXT`. Muchos entornos de producción (como brokers gestionados o Redpanda con seguridad habilitada) requieren autenticación SASL (por ejemplo, `SASL_PLAINTEXT` con el mecanismo `SCRAM-SHA-256`). Sin este soporte, el SDK no puede emitir eventos a estos entornos.

## Decisión

Añadir campos opcionales de SASL a la estructura `KafkaConfig` de forma que sea totalmente retrocompatible.

1. **Campos en `KafkaConfig`**: Añadir `security_protocol`, `sasl_mechanism`, `sasl_username` y `sasl_password` como `Option<String>`.
2. **Configuración Condicional**: En `KafkaTransport::new`, configurar las propiedades de `rdkafka` solo si los campos correspondientes son `Some`.
3. **Valor por defecto**: Mantener `None` en la implementación de `Default` para asegurar que el comportamiento por defecto siga siendo `PLAINTEXT`.

## Consecuencias

- **Positivas**: El SDK ahora puede operar en entornos Kafka/Redpanda protegidos.
- **Positivas**: No se introducen cambios disruptivos (breaking changes) para los usuarios actuales.
- **Negativas**: Ligero aumento en la complejidad de la estructura de configuración.
