package cl.duoc.pedidos360.kafka_admin_service.exception;

/** Kafka rechazó los datos enviados (config inválida, etc.) -> 400 */
public class BadRequestException extends RuntimeException {
    public BadRequestException(String message) {
        super(message);
    }
}
