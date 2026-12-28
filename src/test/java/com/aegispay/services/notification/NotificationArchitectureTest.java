package com.aegispay.services.notification;

import com.aegispay.sdk.testing.AegisArchRules;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

class NotificationArchitectureTest {

    @Test
    void enforcesPureEdaAndHexagonalBoundaries() {
        var classes = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("com.aegispay.services.notification");

        AegisArchRules.domainMustBeFrameworkFree("com.aegispay.services.notification.domain..").check(classes);
        AegisArchRules.edaServiceMustNotExposeHttpEndpoints("com.aegispay.services.notification..").check(classes);
        AegisArchRules.noRawMongoCollectionOutsidePersistenceSdk().check(classes);
        AegisArchRules.noThreadLocalInServices().check(classes);
        AegisArchRules.noStdoutOrStderrLogging().check(classes);
    }
}
