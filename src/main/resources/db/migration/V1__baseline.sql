-- The schema as Hibernate built it before Flyway. Databases from that time are taken over as version 1 without running this.

CREATE TABLE public.alerts (
    id uuid NOT NULL,
    acknowledged_as_admin boolean,
    acknowledged_at timestamp(6) with time zone,
    acknowledged_by uuid,
    created_at timestamp(6) with time zone NOT NULL,
    escalated_from uuid,
    escalation_level integer,
    escalation_state character varying(255) NOT NULL,
    escalation_stop_reason character varying(255),
    escalation_stopped_at timestamp(6) with time zone,
    escalation_stopped_by uuid,
    next_escalation_at timestamp(6) with time zone,
    patient_id uuid,
    public_id uuid NOT NULL,
    requires_ack boolean,
    resolved_at timestamp(6) with time zone,
    severity character varying(255),
    source_event_id character varying(255) NOT NULL,
    target_user_id uuid,
    task_public_id uuid,
    type character varying(255) NOT NULL,
    ward_id uuid,
    ward_unresolved boolean NOT NULL,
    CONSTRAINT alerts_escalation_state_check CHECK (escalation_state IN ('PENDING', 'ACKNOWLEDGE', 'ESCALATED')),
    CONSTRAINT alerts_severity_check CHECK (severity IN ('CRITICAL', 'HIGH', 'INFO')),
    CONSTRAINT alerts_type_check CHECK (type IN ('PATIENT_EMERGENCY_DECLARED', 'MEDICATION_OVERDUE', 'ACUITY_ESCALATION', 'STAFF_REACHABILITY_NUDGE', 'TASK_OVERDUE', 'MEDICATION_ADMINISTERED'))
);

CREATE TABLE public.escalations (
    id uuid NOT NULL,
    alert_public_id uuid,
    automatic boolean,
    created_at timestamp(6) with time zone NOT NULL,
    level integer,
    public_id uuid,
    raised_by uuid NOT NULL,
    reason text NOT NULL,
    resolution_note text,
    resolved_at timestamp(6) with time zone,
    resolved_automatically boolean,
    resolved_by uuid,
    source_event character varying(255),
    status character varying(255) NOT NULL,
    target_id uuid NOT NULL,
    target_type character varying(255) NOT NULL,
    ward_id uuid,
    CONSTRAINT escalations_status_check CHECK (status IN ('OPEN', 'RESOLVED'))
);

CREATE TABLE public.failed_alerts (
    id uuid NOT NULL,
    cause character varying(255) NOT NULL,
    event_type character varying(255) NOT NULL,
    failed_at timestamp(6) with time zone NOT NULL,
    patient_id uuid,
    source_event_id character varying(255) NOT NULL,
    ward_id uuid
);

CREATE TABLE public.handled_events (
    match_key character varying(100) NOT NULL,
    handled_at timestamp(6) with time zone NOT NULL,
    handled_by uuid,
    reason character varying(255) NOT NULL
);

CREATE TABLE public.notification_templates (
    id uuid NOT NULL,
    body_template text NOT NULL,
    channel character varying(255) NOT NULL,
    event_type character varying(255) NOT NULL,
    language character varying(255) NOT NULL,
    CONSTRAINT notification_templates_channel_check CHECK (channel IN ('SMS', 'EMAIL', 'IN_APP'))
);

CREATE TABLE public.sent_notifications (
    id uuid NOT NULL,
    channel character varying(255) NOT NULL,
    event_type character varying(255) NOT NULL,
    failure_reason character varying(255),
    idempotency_key character varying(255) NOT NULL,
    patient_id uuid,
    recipient character varying(255) NOT NULL,
    resent_at timestamp(6) with time zone,
    resent_by uuid,
    sent_at timestamp(6) with time zone NOT NULL,
    status character varying(255) NOT NULL,
    CONSTRAINT sent_notifications_channel_check CHECK (channel IN ('SMS', 'EMAIL', 'IN_APP')),
    CONSTRAINT sent_notifications_status_check CHECK (status IN ('SENT', 'FAILED'))
);

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT alerts_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.escalations
    ADD CONSTRAINT escalations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.failed_alerts
    ADD CONSTRAINT failed_alerts_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.handled_events
    ADD CONSTRAINT handled_events_pkey PRIMARY KEY (match_key);

ALTER TABLE ONLY public.notification_templates
    ADD CONSTRAINT notification_templates_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sent_notifications
    ADD CONSTRAINT sent_notifications_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT uk45ruty656rh9s2k9cm999k17l UNIQUE (source_event_id);

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT ukjtytt07vjyw3wldv4761etlpv UNIQUE (public_id);

ALTER TABLE ONLY public.sent_notifications
    ADD CONSTRAINT uknuq2ktmqipydelpj36c2q7mbl UNIQUE (idempotency_key);

ALTER TABLE ONLY public.failed_alerts
    ADD CONSTRAINT ukp2awf2futgginjcd1677qg4t0 UNIQUE (source_event_id);

