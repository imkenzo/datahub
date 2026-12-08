package io.datahubproject.openlineage.registry;

import com.linkedin.common.FabricType;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Applies DataHub's platform instance registry to one dataset, after the recipe's own config. The
 * config always wins: a claim only fills an instance the config leaves empty, and an env the config
 * did not set. A claim that disagrees with a configured instance is reported as drift.
 */
@Slf4j
public final class PlatformInstanceResolution {

  /** An env, and whether config set it rather than a default. */
  public record ResolvedEnv(@Nonnull FabricType value, boolean explicit) {}

  /** The instance and env to build the dataset URN with. */
  public record Result(@Nullable String platformInstance, @Nonnull FabricType env) {}

  // Bounded so a long-running GMS does not grow it without limit; past the bound drift is only
  // logged at debug.
  private static final Set<String> REPORTED_DRIFT = ConcurrentHashMap.newKeySet();
  private static final int MAX_REPORTED_DRIFT = 1000;

  private PlatformInstanceResolution() {}

  @Nonnull
  public static Result resolve(
      @Nonnull PlatformInstanceRegistry registry,
      @Nonnull String connectionKey,
      @Nullable String platform,
      @Nullable String configuredInstance,
      @Nonnull ResolvedEnv env) {
    Optional<PlatformInstanceRegistry.Claim> claim = lookup(registry, connectionKey, platform);
    if (claim.isEmpty()) {
      return new Result(configuredInstance, env.value());
    }
    if (configuredInstance != null) {
      if (!configuredInstance.equals(claim.get().instance())) {
        reportDrift(
            loggableNamespace(connectionKey, platform), configuredInstance, claim.get().instance());
      }
      return new Result(configuredInstance, env.value());
    }
    FabricType resolvedEnv = env.explicit() ? env.value() : claimEnv(claim.get(), env.value());
    return new Result(claim.get().instance(), resolvedEnv);
  }

  /**
   * The normalized connection key, for logs. OpenLineage namespaces can carry user:password@ (e.g.
   * from a JDBC URL); the key keeps only platform and host.
   */
  @Nonnull
  public static String loggableNamespace(@Nullable String namespace, @Nullable String platform) {
    try {
      String normalized = ConnectionKeys.normalizeNamespace(namespace, platform);
      return normalized != null ? normalized : "<namespace without a connection key>";
    } catch (RuntimeException | LinkageError e) {
      return "<unparseable namespace>";
    }
  }

  private static Optional<PlatformInstanceRegistry.Claim> lookup(
      PlatformInstanceRegistry registry, String namespace, String platform) {
    try {
      return registry.lookup(namespace, platform);
    } catch (RuntimeException | LinkageError e) {
      // The registry only ever adds an instance; failing to read it must not fail the dataset. A
      // LinkageError too: a broken agent jar must cost lookups, not every dataset URN.
      log.warn(
          "Platform instance registry lookup failed for {}: {}",
          loggableNamespace(namespace, platform),
          e.getClass().getSimpleName());
      return Optional.empty();
    }
  }

  private static FabricType claimEnv(PlatformInstanceRegistry.Claim claim, FabricType fallback) {
    if (claim.env() == null) {
      return fallback;
    }
    try {
      return FabricType.valueOf(claim.env());
    } catch (IllegalArgumentException e) {
      return fallback;
    }
  }

  private static void reportDrift(String namespace, String configured, String claimed) {
    String message =
        String.format(
            "%s: configured platform instance '%s', registry claim '%s'",
            namespace, configured, claimed);
    if (REPORTED_DRIFT.size() < MAX_REPORTED_DRIFT && REPORTED_DRIFT.add(message)) {
      log.warn("Platform instance drift (config wins) {}", message);
    } else {
      log.debug("Platform instance drift (config wins) {}", message);
    }
  }
}
