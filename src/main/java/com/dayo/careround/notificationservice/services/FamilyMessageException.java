package com.dayo.careround.notificationservice.services;

public class FamilyMessageException extends RuntimeException {
    public FamilyMessageException(RuntimeException cause) {
        super("The family message could not be sent: " + cause.getClass().getSimpleName(), cause); // shown in the -dlt headers
    }
}
