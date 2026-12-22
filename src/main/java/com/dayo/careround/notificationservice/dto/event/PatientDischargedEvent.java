package com.dayo.careround.notificationservice.dto.event;

import java.time.Instant;
import java.util.UUID;

// From patient-service (schemaVersion 1) once a discharge has committed. wardId is the ward discharged from.
public record PatientDischargedEvent(
        Integer schemaVersion,
        UUID patientPublicId,
        UUID wardId,
        Instant dischargedAt,
        UUID dischargedBy,
        UUID dischargeNoteId
) {}
