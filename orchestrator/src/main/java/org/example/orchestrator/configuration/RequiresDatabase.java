package org.example.orchestrator.configuration;

import org.springframework.context.annotation.Profile;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a bean that cannot exist without a live database, so it is skipped under the
 * {@code datagen-infra} profile.
 *
 * <p>Data generation writes files and exits; it excludes the DataSource, Hibernate and Flyway
 * autoconfiguration entirely, which means the JPA repositories are absent and anything wired to
 * them fails at context refresh. Gating each such bean individually is easy to forget — this
 * annotation exists so the intent is greppable and a new DB-backed service can be opted out with
 * one line instead of rediscovering the profile name.
 *
 * @see org.example.orchestrator.datagen.ControlledOutput
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Profile("!datagen-infra")
public @interface RequiresDatabase {
}
