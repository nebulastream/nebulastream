package nes.calcite;

/**
 * A query that is wrong, found by our planner rather than by Calcite's parser or validator: the response reports it as
 * invalid (PlanResponse.unsupported is false), as the C++ side then reports an invalid query.
 */
public final class InvalidQuery extends RuntimeException {
    public InvalidQuery(String message) {
        super(message);
    }

    public InvalidQuery(String message, Throwable cause) {
        super(message, cause);
    }
}
