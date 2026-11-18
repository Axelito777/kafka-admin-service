# kafka-admin-service (puerto 8089)

Microservicio de **administración de Kafka** para Pedidos360. Usa el `AdminClient` de Kafka (construido a
partir del `KafkaAdmin` de spring-kafka) para gestionar tópicos y consultar grupos de consumidores.

- No crea tópicos al arrancar (`autoCreate=false`, sin beans `NewTopic`). Los tópicos oficiales los crea
  `kafka-infra/create-topics.sh`.
- `payment-attempts` y `user-events` están **protegidos**: no se pueden borrar (409).
- En el proyecto solo deben existir esos 2 tópicos. `POST /topics` existe como herramienta de
  administración (pruebas/demos), no para agregar tópicos al sistema.

## Seguridad
El API Gateway valida la firma del JWT. Este servicio solo lee el payload (método `extraerClaim`, igual que
en `OrderController`) y exige que el claim `roles` contenga **`Admin`**. Aplica solo a `/kafka-admin/**`.

| Caso | Respuesta |
|---|---|
| Falta el header `Authorization`, o no es `Bearer <jwt>` legible | **401** |
| Token legible, pero `roles` no existe, no es una lista o no contiene `Admin` | **403** |

En Postman: pestaña **Authorization → Bearer Token** con un token de Entra ID de un usuario con rol Admin.

## Endpoints

Base: `http://localhost:8089/kafka-admin`

| Método | Ruta | Qué hace | Éxito |
|---|---|---|---|
| GET | `/topics` | Lista tópicos (sin internos) con particiones, RF y si está protegido | 200 |
| POST | `/topics` | Crea un tópico | 201 |
| GET | `/topics/{name}` | Particiones (líder, réplicas, ISR) y configs no-default | 200 |
| DELETE | `/topics/{name}` | Elimina un tópico (no protegido) | 204 |
| PUT | `/topics/{name}/config` | Cambia configs del tópico | 200 |
| PUT | `/topics/{name}/partitions` | Aumenta particiones | 200 |
| GET | `/consumer-groups` | Lista grupos de consumidores con su estado | 200 |
| GET | `/consumer-groups/{groupId}` | Offset actual, final y lag por partición | 200 |

### POST /topics
```json
{ "name": "demo-topic", "partitions": 3, "replicationFactor": 3 }
```
- `name`: letras, números, `.`, `_`, `-` (máx. 249).
- `replicationFactor`: entre 1 y **3** (la cantidad de brokers). Si es mayor → 400:
  `"replicationFactor no puede ser mayor que la cantidad de brokers del clúster (3)"`.
- Si ya existe → 409.

### GET /topics/{name}
Respuesta de ejemplo:
```json
{
  "name": "payment-attempts",
  "protegido": true,
  "replicationFactor": 3,
  "partitions": [
    { "partition": 0, "leader": 1, "replicas": [1, 2, 3], "isr": [1, 2, 3] }
  ],
  "configs": { "cleanup.policy": "delete", "min.insync.replicas": "2", "retention.ms": "604800000" }
}
```
- `leader`: broker que atiende la partición. `isr`: réplicas al día. Si un broker cae, desaparece del ISR.
- `configs`: solo las que **no** son el valor por defecto de Kafka (para que se lea fácil).

### DELETE /topics/{name}
Sin body. Para `payment-attempts` o `user-events` responde **409**:
`"El tópico 'payment-attempts' es parte de Pedidos360 y no se puede eliminar. ..."`.

### PUT /topics/{name}/config
```json
{ "configs": { "retention.ms": "172800000" } }
```
Solo modifica las claves enviadas (las demás quedan igual). Devuelve el detalle actualizado.
Valor inválido para Kafka → 400.

### PUT /topics/{name}/partitions
```json
{ "totalPartitions": 6 }
```
Es el **total final**, no cuántas se agregan. Kafka **no permite reducir** particiones: si el valor es
igual o menor al actual → 409. Ojo: aumentar particiones cambia a qué partición va cada clave.

### GET /consumer-groups/{groupId}
```json
{
  "groupId": "ms-pago-group",
  "state": "Stable",
  "members": 1,
  "totalLag": 5,
  "partitions": [
    { "topic": "payment-attempts", "partition": 0, "currentOffset": 10, "endOffset": 15, "lag": 5 }
  ]
}
```
`lag = endOffset - currentOffset` = mensajes que el grupo aún no procesa. Grupo inexistente → 404.

## Errores
Todas las respuestas de error tienen este formato:
```json
{ "timestamp": "...", "status": 409, "error": "Conflict", "message": "...", "path": "/kafka-admin/topics/user-events", "details": null }
```
| Código | Cuándo |
|---|---|
| 400 | Body inválido (`details` lista los errores) o Kafka rechaza la config |
| 401 / 403 | Ver Seguridad |
| 404 | Tópico o grupo inexistente |
| 409 | Tópico protegido, ya existe, o intento de reducir particiones |
| 503 | Kafka no respondió dentro de `KAFKA_ADMIN_TIMEOUT_MS` |

## Variables de entorno
| Variable | Por defecto | Descripción |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Brokers (ej. `host:9092,host:9093,host:9094`) |
| `KAFKA_ADMIN_TIMEOUT_MS` | `5000` | Espera máxima a Kafka antes de responder 503 |
| `SPRING_PROFILES_ACTIVE` | — | `prod` en el servidor |

## Cómo probarlo
```bash
mvn clean package                  # compila y corre los tests (no necesitan Kafka)
KAFKA_BOOTSTRAP_SERVERS=host:9092,host:9093,host:9094 java -jar target/kafka-admin-service-0.0.1-SNAPSHOT.jar

docker build -t kafka-admin-service .
docker run -d --name kafka-admin-service -p 8089:8089 --env-file .env kafka-admin-service
```
Prueba rápida sin Kafka: `GET /kafka-admin/topics` sin token → 401; con token Admin y Kafka apagado → 503.
