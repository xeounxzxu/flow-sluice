package io.github.xeounxzxu.flowsluice;

import org.jspecify.annotations.Nullable;

/** Raised by a {@link PolicyStore} when the backing store is unavailable or rejects an operation. */
public class PolicyStoreException extends RuntimeException {

    public PolicyStoreException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
