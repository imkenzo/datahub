"""Resolve the platform instance of a connection from the registry snapshot.

Consumers walk a two-rung ladder: their own instance config first, then the registry.
The registry is only consulted for connections the consumer configured nothing for, so
the URN it replaces is the instance-less one. A configured instance that disagrees with
the registry is reported as drift and changes nothing, unless the operator opted in.
"""

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Dict, Optional, Sequence, Set, Tuple, TypeVar, Union

from datahub.ingestion.api.report import Report
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.utilities.lossy_collections import LossyList, LossySet

if TYPE_CHECKING:
    from datahub.ingestion.api.source import SourceReport
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)

_Env = TypeVar("_Env", str, Optional[str])


@dataclass(frozen=True)
class RegistryEntry:
    instance: Optional[str]
    env: Optional[str]


@dataclass(frozen=True)
class Resolution:
    """The outcome of a lookup. ``resolved`` with ``instance=None`` is a hit: the
    connection is claimed with no instance, so the URN carries none."""

    resolved: bool
    instance: Optional[str] = None
    env: Optional[str] = None
    from_registry: bool = False

    def env_or(self, env: _Env, env_is_default: bool) -> Union[_Env, str]:
        """The env to build the URN with. Every consumer takes the claim's env through
        here: it replaces the consumer's only when the instance came from a claim and
        the consumer's env came from a default, so a job that sets DEV on purpose
        keeps DEV."""
        if self.from_registry and env_is_default and self.env:
            return self.env
        return env


UNRESOLVED = Resolution(resolved=False)


@dataclass
class PlatformInstanceRegistryReport(Report):
    snapshot_loaded: bool = False
    snapshot_entries: int = 0
    snapshot_error: Optional[str] = None
    # Set when the server builds connection keys differently from this client. Keys
    # the two disagree on do not resolve, and nothing else says why.
    normalizer_version_mismatch: Optional[str] = None
    resolved_from_registry: int = 0
    unresolved: int = 0
    unresolved_namespaces: LossySet[str] = field(default_factory=LossySet)
    drift: LossyList[str] = field(default_factory=LossyList)
    # Connections the recipe maps itself whose server could not be read, so they were
    # not compared with the registry. The recipe's mapping is used as it is.
    not_checked: LossySet[str] = field(default_factory=LossySet)


class PlatformInstanceResolver:
    """Looks connections up in a snapshot loaded once, in memory.

    Every failure fails open: a resolver that could not load its snapshot resolves
    nothing, and the consumer emits exactly what it emits today.
    """

    def __init__(
        self,
        entries: Dict[Tuple[str, str], RegistryEntry],
        report: PlatformInstanceRegistryReport,
        registry_overrides_config: bool = False,
        source_report: Optional["SourceReport"] = None,
    ) -> None:
        self._entries = entries
        self.report = report
        self.registry_overrides_config = registry_overrides_config
        # Where drift is raised as a warning, so it shows with the run's other
        # warnings rather than only in the registry counters.
        self.source_report = source_report
        self._warned_drift: Set[str] = set()

    @classmethod
    def empty(
        cls, report: Optional[PlatformInstanceRegistryReport] = None
    ) -> "PlatformInstanceResolver":
        return cls({}, report or PlatformInstanceRegistryReport())

    @classmethod
    def from_graph(
        cls,
        graph: Optional["DataHubGraph"],
        report: Optional[PlatformInstanceRegistryReport] = None,
        platforms: Optional[Sequence[str]] = None,
        registry_overrides_config: bool = False,
        source_report: Optional["SourceReport"] = None,
    ) -> "PlatformInstanceResolver":
        report = report or PlatformInstanceRegistryReport()
        if graph is None:
            report.snapshot_error = "no DataHub connection; registry not consulted"
            return cls({}, report, registry_overrides_config, source_report)
        try:
            snapshot = graph.get_platform_instance_snapshot(platforms)
        except Exception as e:
            logger.warning(
                f"Could not load the platform instance registry; continuing without it: {e}"
            )
            report.snapshot_error = str(e)
            return cls({}, report, registry_overrides_config, source_report)
        if not isinstance(snapshot, dict):
            report.snapshot_error = (
                "server does not serve the platform instance registry"
            )
            return cls({}, report, registry_overrides_config, source_report)
        return cls.from_snapshot(
            snapshot, report, registry_overrides_config, source_report
        )

    @classmethod
    def from_snapshot(
        cls,
        snapshot: dict,
        report: Optional[PlatformInstanceRegistryReport] = None,
        registry_overrides_config: bool = False,
        source_report: Optional["SourceReport"] = None,
    ) -> "PlatformInstanceResolver":
        report = report or PlatformInstanceRegistryReport()
        server_version = snapshot.get("normalizerVersion")
        if server_version is not None and server_version != NORMALIZER_VERSION:
            report.normalizer_version_mismatch = (
                f"server {server_version}, client {NORMALIZER_VERSION}: some "
                "connections may not resolve. Upgrade the older side."
            )
            logger.warning(
                "Platform instance registry normalizer version mismatch: "
                f"{report.normalizer_version_mismatch}"
            )
        entries: Dict[Tuple[str, str], RegistryEntry] = {}
        for raw in snapshot.get("entries") or []:
            platform, key = raw.get("platform"), raw.get("key")
            if platform and key:
                entries[(platform, key)] = RegistryEntry(
                    instance=raw.get("instance"), env=raw.get("env")
                )
        report.snapshot_loaded = True
        report.snapshot_entries = len(entries)
        return cls(entries, report, registry_overrides_config, source_report)

    @property
    def has_claims(self) -> bool:
        """Whether any lookup can hit. Consumers skip extra work (e.g. fetching server
        hostnames) when it cannot."""
        return bool(self._entries)

    def lookup(self, key: ConnectionKey) -> Resolution:
        entry = self._entries.get((key.platform, key.id))
        if entry is None:
            return UNRESOLVED
        return Resolution(
            resolved=True,
            instance=entry.instance,
            env=entry.env,
            from_registry=True,
        )

    def resolve(
        self,
        platform: str,
        connection: Optional[str],
        configured_instance: Optional[str] = None,
    ) -> Resolution:
        """Rungs 1 and 2 of the ladder for one connection.

        ``configured_instance`` is what the consumer's own config gave (None when it
        configured nothing for this connection). It wins, and a disagreeing claim is
        reported as drift, unless ``registry_overrides_config`` is set.
        """
        key = make_connection_key(connection, platform) if connection else None
        found = self.lookup(key) if key is not None else UNRESOLVED

        if configured_instance is not None:
            if found.resolved and found.instance != configured_instance:
                self._report_drift(key, configured_instance, found)
                if self.registry_overrides_config:
                    self.report.resolved_from_registry += 1
                    return found
            return Resolution(resolved=True, instance=configured_instance)

        if found.resolved:
            self.report.resolved_from_registry += 1
            return found
        self.report.unresolved += 1
        if key is not None:
            self.report.unresolved_namespaces.add(key.namespace)
        return UNRESOLVED

    def _report_drift(
        self, key: Optional[ConnectionKey], configured: str, found: Resolution
    ) -> None:
        assert key is not None
        message = (
            f"{key.namespace}: configured instance {configured!r}, "
            f"registry claim {found.instance!r}"
        )
        if message not in self._warned_drift:
            self._warned_drift.add(message)
            self.report.drift.append(message)
            if self.source_report is not None:
                self.source_report.warning(
                    title="Platform instance drift",
                    message=(
                        "A connection this recipe maps to a platform instance is claimed "
                        "for a different one in DataHub's platform instance registry. "
                        + (
                            "The registry claim is used (registry_overrides_config)."
                            if self.registry_overrides_config
                            else "The recipe's mapping is used."
                        )
                    ),
                    context=message,
                )
