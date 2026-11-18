package cl.duoc.pedidos360.kafka_admin_service.exception;

/** Sin token o token ilegible -> 401 */
public class UnauthorizedException extends RuntimeException {
    public UnauthorizedException(String message) {
        super(message);
    }
}
