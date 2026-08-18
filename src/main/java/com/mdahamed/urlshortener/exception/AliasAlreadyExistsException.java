package com.mdahamed.urlshortener.exception;

public class AliasAlreadyExistsException extends RuntimeException {
    public AliasAlreadyExistsException(String alias) {
        super("Short code or alias already in use: " + alias);
    }
}
