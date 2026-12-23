package com.dayo.careround.notificationservice.services;

import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.IncorrectResultSizeDataAccessException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.TransactionException;

/** Tells a database that is away, full or read-only (waiting helps) from a mistake in the code or the data (it never will). */
public final class DatabaseOutage {

    private DatabaseOutage() {}

    public static boolean causes(Throwable failure) {
        boolean database = false;
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof DataIntegrityViolationException || t instanceof InvalidDataAccessApiUsageException
                    || t instanceof IncorrectResultSizeDataAccessException || t instanceof InvalidDataAccessResourceUsageException
                    || t instanceof IllegalTransactionStateException) return false;
            database |= t instanceof DataAccessException || t instanceof TransactionException;
        }
        return database;
    }
}
