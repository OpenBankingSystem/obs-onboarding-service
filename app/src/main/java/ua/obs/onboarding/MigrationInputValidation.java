package ua.obs.onboarding;

import java.time.Clock;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import ua.obs.onboarding.api.v1.*;

final class MigrationInputValidation {
    private MigrationInputValidation() { }

    static BeginOnboardingRequest employee(BeginOnboardingRequest request, Clock clock) {
        if (request.getSerializedSize()>60000 || !request.getUnknownFields().asMap().isEmpty()
                || request.hasMembershipPolicy() || !request.hasPersonal()) throw Errors.invalid();
        InputValidation.text(request.getIdempotencyKey(),128);
        InputValidation.identifier(request.getLegalEntityId());
        InputValidation.text(request.getSourceSystem(),100); InputValidation.text(request.getSourceSubjectId(),255);
        String login=login(request.getLoginIdentifier());
        ProfileInputValidation.personal(request.getPersonal(),LocalDate.now(clock));
        if(request.hasSettings()) ProfileInputValidation.settings(request.getSettings());
        version(request.getRulesVersion()); legacy(request.getLegacyRolesList()); legacy(request.getLegacyPermissionsList());
        return request.toBuilder().setLoginIdentifier(login).build();
    }

    static BeginCompanyMigrationRequest batch(BeginCompanyMigrationRequest request, Clock clock) {
        if(request.getSerializedSize()>512000 || !request.getUnknownFields().asMap().isEmpty()
                || request.getEmployeesCount()<1 || request.getEmployeesCount()>100) throw Errors.invalid();
        InputValidation.text(request.getIdempotencyKey(),128); InputValidation.text(request.getSourceSystem(),100);
        version(request.getRulesVersion());
        if(request.getLegalEntityId().isEmpty()==!request.hasCompanyDetails()) throw Errors.invalid();
        if(!request.getLegalEntityId().isEmpty()) InputValidation.identifier(request.getLegalEntityId());
        if(request.hasCompanyDetails()) {
            var company=request.getCompanyDetails();
            InputValidation.text(company.getLegalName(),255);
            if(!company.hasIdentifier() || !company.hasBankReference() || !company.hasResident() || company.getKindValue()<1 || company.getKindValue()>4
                    || !company.getUnknownFields().asMap().isEmpty()) throw Errors.invalid();
            InputValidation.text(company.getBankReference().getProviderCode(),64);
            InputValidation.text(company.getBankReference().getBankClientId(),100);
        }
        var sources=new HashSet<String>(); var logins=new HashSet<String>();
        var normalized=request.toBuilder().clearEmployees();
        for(var e:request.getEmployeesList()) {
            if(!e.getUnknownFields().asMap().isEmpty() || !e.hasPersonal()) throw Errors.invalid();
            InputValidation.text(e.getSourceSubjectId(),255); String login=login(e.getLoginIdentifier());
            if(!sources.add(e.getSourceSubjectId()) || !logins.add(login)) throw Errors.invalid();
            ProfileInputValidation.personal(e.getPersonal(),LocalDate.now(clock));
            if(e.hasSettings()) ProfileInputValidation.settings(e.getSettings());
            legacy(e.getLegacyRolesList()); legacy(e.getLegacyPermissionsList());
            normalized.addEmployees(e.toBuilder().setLoginIdentifier(login));
        }
        return normalized.build();
    }
    private static String login(String value) {
        String login=InputValidation.text(value,255).strip().toLowerCase(Locale.ROOT);
        if(!login.matches("[a-z0-9][a-z0-9._-]{2,63}")) throw Errors.invalid();
        return login;
    }
    private static void version(String value) {
        InputValidation.text(value,100);
        if(!value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,99}")) throw Errors.invalid();
    }
    private static void legacy(List<String> values) {
        if(values.size()>100) throw Errors.invalid();
        for(String value:values) InputValidation.text(value,255);
    }
}
