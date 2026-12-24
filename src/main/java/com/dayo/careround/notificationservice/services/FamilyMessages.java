package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.NotificationTemplate;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.repositories.NotificationTemplateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.Map;

/**
 * The text a family receives: the notification_templates row in the contact's language, else the English row, else the
 * built-in English text. Never any clinical detail.
 */
@Component
@RequiredArgsConstructor
public class FamilyMessages {

    static final String DEFAULT_LANGUAGE = "en";
    private static final Map<String, String> BUILT_IN = Map.of(
            "PATIENT_REVIEW_COMPLETED", "There is an update regarding your family member. Please contact the ward.",
            "PATIENT_EMERGENCY_DECLARED", "Please contact the ward immediately regarding your family member.",
            "NOK_VERIFICATION_REQUESTED", "Your CareRound code is {code}. Read it to the ward staff to receive updates. It expires in 10 minutes.");
    // Staff type the language freely ("Igbo", "ig").
    private static final Map<String, String> CODES = Map.of("english", "en", "igbo", "ig", "yoruba", "yo", "hausa", "ha");

    private final NotificationTemplateRepository templates;

    public String text(String eventType, String languagePreference) {
        return text(eventType, languagePreference, Map.of());
    }

    public String text(String eventType, String languagePreference, Map<String, String> values) {
        String language = code(languagePreference);
        String text = fromTemplate(eventType, language, values);
        if (text == null && !DEFAULT_LANGUAGE.equals(language)) text = fromTemplate(eventType, DEFAULT_LANGUAGE, values);
        return text != null ? text : fill(BUILT_IN.get(eventType), values);
    }

    private String fromTemplate(String eventType, String language, Map<String, String> values) {
        return templates.findFirstByEventTypeAndLanguageAndChannelOrderById(eventType, language, NotificationChannel.SMS)
                .map(NotificationTemplate::getBodyTemplate)
                // Every value must be used, and no placeholder left over: a broken template is worse than English.
                .filter(t -> values.keySet().stream().allMatch(k -> t.contains("{" + k + "}")))
                .map(t -> fill(t, values)).filter(t -> !t.isBlank() && !t.contains("{")).orElse(null);
    }

    private static String fill(String template, Map<String, String> values) {
        for (Map.Entry<String, String> v : values.entrySet()) template = template.replace("{" + v.getKey() + "}", v.getValue());
        return template;
    }

    static String code(String languagePreference) {
        String l = languagePreference == null ? "" : languagePreference.strip().toLowerCase(Locale.ROOT);
        return l.isEmpty() ? DEFAULT_LANGUAGE : CODES.getOrDefault(l, l);
    }
}
