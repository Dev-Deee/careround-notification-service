package com.dayo.careround.notificationservice.escalation;

// Stored by name in a plain varchar column (no CHECK constraint to widen when a reason is added).
public enum StopReason {
    ACKNOWLEDGED("Alert acknowledged"),
    ADMIN_ANSWERED("An administrator is phoning the ward"),
    EMERGENCY_RESOLVED("Emergency resolved"),
    MEDICATION_ADMINISTERED("Medication administered"),
    TASK_COMPLETED("Task completed"),
    TASK_CANCELLED("Task cancelled"),
    PATIENT_DISCHARGED("Patient discharged");

    private final String note;

    StopReason(String note) {
        this.note = note;
    }

    public String note() {
        return note;
    }
}
