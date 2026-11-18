package cl.duoc.pedidos360.kafka_admin_service.exception;

/** Kafka no respondió a tiempo -> 503 */
public class KafkaUnavailableException extends RuntimeException {
    public KafkaUnavailableException(String message) {
        super(message);
    }
}
