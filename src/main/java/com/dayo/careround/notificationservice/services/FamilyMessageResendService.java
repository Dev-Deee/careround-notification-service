package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.SentNotification;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.enums.NotificationStatus;
import com.dayo.careround.notificationservice.data.repositories.SentNotificationRepository;
import com.dayo.careround.notificationservice.exception.DownstreamServiceUnavailableException;
import com.dayo.careround.notificationservice.exception.NotificationNotFoundException;
import com.dayo.careround.notificationservice.exception.ResendRefusedException;
import com.dayo.careround.notificationservice.grpc.EmergencyStatusClient;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.roundservice.grpc.EmergencyStatusResponse;
import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/** Resends a FAILED family message. Everything that decides whether it may go is asked again now, not taken from the record. */
@Service
@RequiredArgsConstructor
public class FamilyMessageResendService {

    private static final String EMERGENCY = "PATIENT_EMERGENCY_DECLARED";
    private static final String EMERGENCY_KEY = "emergency-declared-";
    private static final Set<String> RESENDABLE = Set.of(EMERGENCY, "PATIENT_REVIEW_COMPLETED");

    private final SentNotificationRepository sentNotifications;
    private final NotificationService notificationService;
    private final NextOfKinClient nextOfKinClient;
    private final EmergencyStatusClient emergencyStatusClient;
    private final FamilyMessages familyMessages;

    // Not transactional: no database lock is held while other services are asked.
    public void resend(UUID id, UUID adminId) {
        SentNotification failed = sentNotifications.findById(id)
                .orElseThrow(() -> new NotificationNotFoundException("No notification " + id));
        String type = failed.getEventType();
        if (failed.getStatus() == NotificationStatus.SENT) throw alreadySent();
        if (!RESENDABLE.contains(type)) {
            throw new ResendRefusedException("NOT_RESENDABLE", "NOK_VERIFICATION_REQUESTED".equals(type)
                    ? "A verification code is not resent: ask for a new one for the contact"
                    : "Only family messages can be resent; for an activation link use resend-activation");
        }
        if (failed.getPatientId() == null) {
            throw new ResendRefusedException("NOT_RESENDABLE", "The record does not say which patient the message was about");
        }

        NextOfKinResponse kin = ask("patient-service", () -> nextOfKinClient.getPrimaryNextOfKin(failed.getPatientId()))
                .orElseThrow(() -> new ResendRefusedException("NO_VERIFIED_CONTACT", "The patient is not known any more"));
        String recipient = kin.getPhone().isBlank() ? kin.getEmail() : kin.getPhone();
        if (!kin.getFound() || recipient.isBlank()) {
            throw new ResendRefusedException("NO_VERIFIED_CONTACT",
                    "No next of kin has verified their phone and agreed to messages; verify the contact first");
        }
        String text = familyMessages.text(type, kin.getLanguagePreference());
        if (EMERGENCY.equals(type)) requireActive(failed.getIdempotencyKey()); // last, just before it goes out

        boolean sent = notificationService.resend(id, kin.getPhone().isBlank() ? NotificationChannel.EMAIL : NotificationChannel.SMS,
                recipient, text, adminId);
        if (!sent) throw alreadySent();
    }

    // The text says "contact the ward immediately". A later emergency of the same patient has its own message.
    private void requireActive(String key) {
        UUID episode;
        try {
            if (!key.startsWith(EMERGENCY_KEY)) throw new IllegalArgumentException();
            episode = UUID.fromString(key.substring(EMERGENCY_KEY.length()));
        } catch (IllegalArgumentException e) {
            throw unknownEmergency();
        }
        EmergencyStatusResponse status = ask("round-service", () -> emergencyStatusClient.get(episode));
        if (!status.getFound()) throw unknownEmergency();
        if (!status.getActive()) {
            throw new ResendRefusedException("EMERGENCY_OVER",
                    "The emergency is over, so the family must not be told to contact the ward immediately");
        }
    }

    private static ResendRefusedException unknownEmergency() {
        return new ResendRefusedException("EMERGENCY_UNKNOWN", "The emergency was not found, so it cannot be shown to be still active");
    }

    private static ResendRefusedException alreadySent() {
        return new ResendRefusedException("ALREADY_SENT", "The message has already been sent");
    }

    private static <T> T ask(String service, Supplier<T> call) {
        try {
            return call.get();
        } catch (StatusRuntimeException e) {
            throw new DownstreamServiceUnavailableException(service + " could not be asked, so nothing was sent; try again");
        }
    }
}
