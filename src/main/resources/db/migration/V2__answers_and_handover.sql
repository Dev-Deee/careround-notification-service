-- An administrator's answer apart from the ward's own, who declared an emergency, and the ward of a failed family message.
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS admin_answered_by uuid;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS admin_answered_at timestamp(6) with time zone;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS raised_by uuid;
ALTER TABLE sent_notifications ADD COLUMN IF NOT EXISTS ward_id uuid;

ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_type_check, ADD CONSTRAINT alerts_type_check CHECK (type IN ('PATIENT_EMERGENCY_DECLARED', 'MEDICATION_OVERDUE', 'ACUITY_ESCALATION', 'STAFF_REACHABILITY_NUDGE', 'TASK_OVERDUE', 'MEDICATION_ADMINISTERED', 'MEDICATION_NOT_GIVEN'));
