package com.dayo.careround.notificationservice.controllers;

import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.enums.NotificationStatus;
import com.dayo.careround.notificationservice.dto.response.AdminNotificationResponse;
import com.dayo.careround.notificationservice.dto.response.FailedAlertResponse;
import com.dayo.careround.notificationservice.dto.response.PageResponse;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import com.dayo.careround.notificationservice.services.AdminNotificationQueryService;
import com.dayo.careround.notificationservice.services.FamilyMessageResendService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

// Delivery log for admins (any ADMIN). Recipients are masked; bodies are never stored.
@RestController
@RequestMapping("/api/v1/admin/notifications")
@RequiredArgsConstructor
@PreAuthorize("hasRole('ADMIN')")
public class AdminNotificationController {

    private final AdminNotificationQueryService adminNotificationQueryService;
    private final FamilyMessageResendService familyMessageResendService;

    @GetMapping
    public ResponseEntity<PageResponse<AdminNotificationResponse>> list(
            @RequestParam(required = false) NotificationStatus status,
            @RequestParam(required = false) NotificationChannel channel,
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer size) {
        return ResponseEntity.ok(adminNotificationQueryService.list(status, channel, page, size));
    }

    // Shortcut for status=FAILED.
    @GetMapping("/failed")
    public ResponseEntity<PageResponse<AdminNotificationResponse>> failed(
            @RequestParam(required = false) NotificationChannel channel,
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer size) {
        return ResponseEntity.ok(adminNotificationQueryService.list(NotificationStatus.FAILED, channel, page, size));
    }

    // Emergency events that ended in the dead letters: no ward alert was raised (or taken off) for them.
    @GetMapping("/failed-alerts")
    public ResponseEntity<PageResponse<FailedAlertResponse>> failedAlerts(
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer size) {
        return ResponseEntity.ok(adminNotificationQueryService.failedAlerts(page, size));
    }

    // Sends a FAILED family message now, to whoever is the verified contact now. 409 with a code when it must not be sent.
    @PostMapping("/{id}/resend")
    public ResponseEntity<Void> resend(@PathVariable UUID id, @AuthenticationPrincipal CareRoundPrincipal principal) {
        familyMessageResendService.resend(id, principal.userId());
        return ResponseEntity.noContent().build();
    }
}
