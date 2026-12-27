package ua.obs.onboarding;
import com.google.protobuf.Struct;
import com.google.protobuf.util.JsonFormat;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Currency;
import java.util.Set;
import java.util.UUID;
import ua.obs.userprofile.api.v1.PersonalData;
import ua.obs.userprofile.api.v1.UserSettings;
/** Early validation mirrors profile input constraints; Profile remains authoritative. */
final class ProfileInputValidation {
    private ProfileInputValidation() { }
    private static UUID uuid(String value) {
        try {
            UUID id = UUID.fromString(value);
            if (!id.toString().equals(value) || id.variant() != 2) throw Errors.invalid();
            return id;
        } catch (IllegalArgumentException ex) { throw Errors.invalid(); }
    }
    static void personal(PersonalData data, LocalDate today) {
        for (var f : data.getDescriptorForType().getFields()) {
            if (f.getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.STRING) continue;
            String value = (String) data.getField(f);
            int limit = switch (f.getName()) {
                case "email", "passport_issued_by", "id_card_issued_by" -> 255;
                case "address" -> 2000;
                case "phone_num", "passport_num", "id_card_number" -> 20;
                case "tin", "foreign_tax_id" -> 50;
                case "passport_series", "postal_code" -> 10;
                case "profile_photo_file_id" -> 36;
                default -> 100;
            };
            if (value.length() > limit || value.chars().anyMatch(Character::isISOControl)) throw Errors.invalid();
        }
        for (String name : new String[]{data.getFirstName(), data.getLastName(), data.getMiddleName()}) {
            if (!name.isEmpty() && !name.matches("[\\p{IsLatin}А-ЩЬЮЯЄІЇҐа-щьюяєіїґ\\p{M} '\u2019\u02bc`–—-]+")) throw Errors.invalid();
        }
        if (data.getFirstName().isBlank() || data.getLastName().isBlank()
                || data.getFirstName().codePoints().noneMatch(Character::isLetter)
                || data.getLastName().codePoints().noneMatch(Character::isLetter)) throw Errors.invalid();
        if (!data.getEmail().isEmpty() && !data.getEmail().matches("[^\\s@]+@[^\\s@]+\\.[^\\s@]+")) throw Errors.invalid();
        if (!data.getPhoneNum().isEmpty() && !data.getPhoneNum().matches("\\+[1-9][0-9]{6,14}")) throw Errors.invalid();
        if (!data.getGender().isEmpty() && !Set.of("MALE", "FEMALE", "OTHER").contains(data.getGender())) throw Errors.invalid();
        if (!data.getPassportType().isEmpty() && !Set.of("PAPER", "ID_CARD").contains(data.getPassportType())) throw Errors.invalid();
        for (String country : new String[]{data.getBirthPlaceCountry(), data.getCitizenshipCountry()}) {
            if (!country.isEmpty() && !country.matches("[A-Z]{2}")) throw Errors.invalid();
        }
        if (!data.getCountryCode().isEmpty() && !data.getCountryCode().matches("[0-9]{3}")) throw Errors.invalid();
        for (String value : new String[]{data.getBirthDate(), data.getPassportIssuedDate()}) {
            if (!value.isEmpty()) {
                try {
                    LocalDate date = LocalDate.parse(value);
                    if (!date.toString().equals(value) || date.isAfter(today)) throw Errors.invalid();
                } catch (java.time.DateTimeException ex) { throw Errors.invalid(); }
            }
        }
        if (!data.getBirthDate().isEmpty() && !data.getPassportIssuedDate().isEmpty()
                && LocalDate.parse(data.getPassportIssuedDate()).isBefore(LocalDate.parse(data.getBirthDate()))) throw Errors.invalid();
        if (!data.getProfilePhotoFileId().isEmpty()) uuid(data.getProfilePhotoFileId());
    }
    static void settings(UserSettings data) {
        if (!Set.of("uk", "en").contains(data.getLanguage())) throw Errors.invalid();
        if (!Set.of("LIGHT", "DARK", "SYSTEM").contains(data.getTheme())) throw Errors.invalid();
        if (!ZoneId.getAvailableZoneIds().contains(data.getTimeZone())) throw Errors.invalid();
        if (!data.getLastCompanyId().isEmpty()) uuid(data.getLastCompanyId());
        if (!data.getPreferredCurrency().isEmpty()) {
            if (!data.getPreferredCurrency().matches("[A-Z]{3}")) throw Errors.invalid();
            try { Currency.getInstance(data.getPreferredCurrency()); } catch (IllegalArgumentException e) { throw Errors.invalid(); }
        }
        String json = data.getTableSettingsJson();
        if (json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 16384) throw Errors.invalid();
        try { JsonFormat.parser().merge(json, Struct.newBuilder()); }
        catch (com.google.protobuf.InvalidProtocolBufferException e) { throw Errors.invalid(); }
    }
}
