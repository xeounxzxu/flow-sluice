package io.github.xeounxzxu.flowsluice;

/** Raised by a {@link PolicyStore} when the backing store is unavailable or rejects an operation. */
public class PolicyStoreException extends RuntimeException {

    public PolicyStoreException(String message, Throwable cause) {
        super(message, cause);
    }
}
