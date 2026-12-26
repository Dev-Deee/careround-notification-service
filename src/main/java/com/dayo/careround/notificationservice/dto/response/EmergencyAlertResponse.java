package com.dayo.careround.notificationservice.dto.response;

import java.time.Instant;
import java.util.UUID;

/** Whether an emergency reached the ward, for the person who declared it. raised=false: nobody has been alerted (yet). */
public record EmergencyAlertResponse(
        UUID episodeId,
        boolean raised,
        UUID alertId,
        Instant raisedAt,
        boolean wardKnown,             // false: only administrators were told, because the patient's ward is not known
        UUID acknowledgedBy,           // a doctor or nurse of the ward
        Instant acknowledgedAt,
        UUID adminAnsweredBy,          // an administrator is phoning the ward; it still rings there
        Instant adminAnsweredAt,
        Instant chargeNurseAlertedAt,  // null: not alerted, or nobody is in charge
        Instant administratorsAlertedAt,
        Instant resolvedAt
) {}
