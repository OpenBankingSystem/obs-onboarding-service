#!/usr/bin/env bash
set -euo pipefail
onboarding_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mvn -B -ntp -f "$onboarding_root/../obs-tls/pom.xml" install -DskipTests
mvn -B -ntp -f "$onboarding_root/../obs-messaging/pom.xml" install -DskipTests
for dependency in obs-auth-service obs-user-profile-service obs-corporate-access-service obs-rule-service; do
  mvn -B -ntp -f "$onboarding_root/../$dependency/pom.xml" -pl api -am install -DskipTests
done
mvn -B -ntp -f "$onboarding_root/pom.xml" package -DskipTests
