package cl.duoc.pedidos360.kafka_admin_service.exception;

/** Token válido pero sin el rol Admin -> 403 */
public class ForbiddenException extends RuntimeException {
    public ForbiddenException(String message) {
        super(message);
    }
}
