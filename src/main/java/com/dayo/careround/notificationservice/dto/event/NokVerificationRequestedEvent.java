package com.dayo.careround.notificationservice.dto.event;

import java.util.UUID;

// Ids only: the phone number and the code are fetched from patient-service over gRPC.
public record NokVerificationRequestedEvent(UUID patientPublicId, UUID nextOfKinId, UUID verificationId) {}
