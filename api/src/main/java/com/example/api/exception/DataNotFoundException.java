package com.example.api.exception;

public class DataNotFoundException extends ApiException {
    public DataNotFoundException(String message) {
        super(message, org.springframework.http.HttpStatus.NOT_FOUND, "DATA_NOT_FOUND");
    }
}
