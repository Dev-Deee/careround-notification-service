package com.dayo.careround.notificationservice.exception;

import lombok.Getter;

// 409 with a code a client can act on.
@Getter
public class ResendRefusedException extends RuntimeException {
    private final String code;

    public ResendRefusedException(String code, String message) {
        super(message);
        this.code = code;
    }
}
