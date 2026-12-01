package com.dayo.careround.notificationservice.controllers;

import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.dto.request.CreateEscalationRequest;
import com.dayo.careround.notificationservice.dto.request.ResolveEscalationRequest;
import com.dayo.careround.notificationservice.dto.response.EscalationResponse;
import com.dayo.careround.notificationservice.dto.response.PageResponse;
import com.dayo.careround.notificationservice.escalation.EscalationService;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

// A nurse must also hold charge right now; the service checks that against ward-service.
@RestController
@RequestMapping("/api/v1/escalations")
@RequiredArgsConstructor
public class EscalationController {

    private final EscalationService escalationService;

    @PostMapping
    @PreAuthorize("hasRole('NURSE') or hasRole('ADMIN')")
    public ResponseEntity<EscalationResponse> create(@Valid @RequestBody CreateEscalationRequest request,
                                                     @AuthenticationPrincipal CareRoundPrincipal principal) {
        return ResponseEntity.status(HttpStatus.CREATED).body(escalationService.create(request, principal));
    }

    @GetMapping
    @PreAuthorize("hasRole('NURSE') or hasRole('ADMIN')")
    public ResponseEntity<PageResponse<EscalationResponse>> list(
            @RequestParam(required = false) EscalationStatus status,
            @RequestParam(required = false) UUID wardId,
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer size,
            @AuthenticationPrincipal CareRoundPrincipal principal) {
        return ResponseEntity.ok(escalationService.list(status, wardId, page, size, principal));
    }

    @PutMapping("/{publicId}/resolve")
    @PreAuthorize("hasRole('ADMIN')")
    public ResponseEntity<EscalationResponse> resolve(@PathVariable UUID publicId,
                                                      @Valid @RequestBody(required = false) ResolveEscalationRequest request,
                                                      @AuthenticationPrincipal CareRoundPrincipal principal) {
        return ResponseEntity.ok(escalationService.resolve(publicId, request == null ? null : request.resolutionNote(), principal));
    }
}
