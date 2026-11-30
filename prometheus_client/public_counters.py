"""Publishing selected Counters with their internal labels removed.

The aid here is a second registry: it collects the original registry once per
scrape, turns the observed ``_total`` values into cumulative per-source sums,
merges those sums by the configured retained labels, and publishes only the
resulting ``_total`` samples.  The per-source bookkeeping is kept in a local
state file so that it survives restarts and can be shared by several scrapers.
"""

from collections.abc import Iterable as _IterableABC, Mapping as _MappingABC
import json
import math
import os
import tempfile
from threading import Lock
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
import weakref

from .metrics_core import (
    METRIC_LABEL_NAME_RE, METRIC_NAME_RE, RESERVED_METRIC_LABEL_NAME_RE, Metric,
)
from .registry import CollectorRegistry

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore


_STATE_VERSION = 1

PUBLIC_COUNTERS_UNAVAILABLE = b'public counters unavailable'
"""Body returned by the WSGI and ASGI apps when publishing fails."""

# Configurations and locks are process-wide, keyed by the absolute state path.
# They make two registries using the same path equivalent to a serial scraper
# even before the on-disk lock is taken.
_config_lock = Lock()
_path_configs: Dict[str, Dict[str, Tuple[str, ...]]] = {}
_path_locks: Dict[str, Lock] = {}


class PublicCountersError(ValueError):
    """Raised when the public counter observations cannot be published."""


# Registries built by public_counters(); the WSGI/ASGI apps turn failures from
# these into a 503 rather than a 500.
_PUBLIC_REGISTRIES: "weakref.WeakSet[CollectorRegistry]" = weakref.WeakSet()
_PUBLIC_REGISTRIES_LOCK = Lock()


def is_public_counters_registry(registry) -> bool:
    with _PUBLIC_REGISTRIES_LOCK:
        return registry in _PUBLIC_REGISTRIES


def _register_public_registry(registry: CollectorRegistry) -> None:
    with _PUBLIC_REGISTRIES_LOCK:
        _PUBLIC_REGISTRIES.add(registry)


def _is_total_sample(metric: Metric, sample_name: str) -> bool:
    if sample_name == metric.name + '_total':
        return True
    # Some collectors build a Metric named like the exposed series already.
    return metric.name.endswith('_total') and sample_name == metric.name


def _configs_equal(
        left: Mapping[str, Sequence[str]],
        right: Mapping[str, Sequence[str]],
) -> bool:
    if set(left) != set(right):
        return False
    return all(set(left[name]) == set(right[name]) for name in left)


def _normalise_config(keep_labels) -> Dict[str, Tuple[str, ...]]:
    if not isinstance(keep_labels, _MappingABC):
        raise PublicCountersError(
            'keep_labels must map counter family names to label names')
    result: Dict[str, Tuple[str, ...]] = {}
    for family, labels in keep_labels.items():
        if not isinstance(family, str) or not METRIC_NAME_RE.match(family):
            raise PublicCountersError(
                'Invalid counter family name: {!r}'.format(family))
        if isinstance(labels, (str, bytes)) or not isinstance(labels, _IterableABC):
            raise PublicCountersError(
                'Labels for {} must be an iterable of label names'.format(family))
        values = tuple(labels)
        for label in values:
            if not isinstance(label, str) or not METRIC_LABEL_NAME_RE.match(label):
                raise PublicCountersError(
                    'Invalid retained label name for {}: {!r}'.format(family, label))
            if RESERVED_METRIC_LABEL_NAME_RE.match(label):
                raise PublicCountersError(
                    'Reserved retained label name for {}: {!r}'.format(family, label))
        if len(set(values)) != len(values):
            raise PublicCountersError(
                'Duplicate retained label name for {}'.format(family))
        result[family] = values
    canonical = set()
    for family in result:
        stripped = family[:-6] if family.endswith('_total') else family
        if stripped in canonical:
            raise PublicCountersError(
                'Counter family {} is configured more than once'.format(stripped))
        canonical.add(stripped)
    return result


def _normalise_path(path) -> Tuple[str, str]:
    if not isinstance(path, (str, os.PathLike)):
        raise PublicCountersError('path must be a filesystem path')
    path = os.fspath(path)
    if not isinstance(path, str) or not path:
        raise PublicCountersError('path must be a non-empty filesystem path')
    return path, os.path.abspath(path)


def _decode_config(value) -> Dict[str, Tuple[str, ...]]:
    if not isinstance(value, dict):
        raise PublicCountersError('Malformed public counter state: bad config')
    result: Dict[str, Tuple[str, ...]] = {}
    for family, labels in value.items():
        if not isinstance(family, str) or not isinstance(labels, list):
            raise PublicCountersError('Malformed public counter state: bad config')
        if not all(isinstance(label, str) for label in labels):
            raise PublicCountersError('Malformed public counter state: bad config')
        if len(set(labels)) != len(labels):
            raise PublicCountersError('Malformed public counter state: bad config')
        result[family] = tuple(labels)
    return result


def _encoded_config(config: Mapping[str, Sequence[str]]) -> Dict[str, List[str]]:
    return {family: sorted(labels) for family, labels in config.items()}


def _persisted_config(path: str) -> Optional[Dict[str, Tuple[str, ...]]]:
    """Return the config recorded in an existing state file, if readable."""
    try:
        with open(path, 'r', encoding='utf-8') as state_file:
            data = json.load(state_file)
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or 'config' not in data:
        return None
    try:
        return _decode_config(data['config'])
    except PublicCountersError:
        return None


def _file_lock(path: str):
    """Best-effort cross-process lock held for a read-modify-write cycle."""
    lock_path = path + '.lock'
    lock_file = open(lock_path, 'a+b')
    if fcntl is not None:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
    return lock_file


def _unlock_file(lock_file) -> None:
    try:
        if fcntl is not None:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    finally:
        lock_file.close()


def _coerce_reading(value, description: str) -> float:
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        raise PublicCountersError(
            'Non-numeric public counter reading for {}'.format(description))
    if not math.isfinite(value):
        raise PublicCountersError(
            'Non-finite public counter reading for {}'.format(description))
    if value < 0:
        raise PublicCountersError(
            'Negative public counter reading for {}'.format(description))
    return value


def _label_key(labels: Mapping[str, str]) -> Tuple[Tuple[str, str], ...]:
    return tuple(sorted(labels.items()))


def _validate_labels(labels, description: str) -> Dict[str, str]:
    if not isinstance(labels, _MappingABC):
        raise PublicCountersError(
            'Invalid labels on public counter source {}'.format(description))
    result = {}
    for name, value in labels.items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise PublicCountersError(
                'Invalid labels on public counter source {}'.format(description))
        result[name] = value
    return result


def _write_state(path: str, payload: dict) -> None:
    """Atomically replace the state file, so a crash leaves one whole batch."""
    directory = os.path.dirname(path) or '.'
    prefix = '.' + os.path.basename(path) + '.'
    fd, temporary = tempfile.mkstemp(prefix=prefix, suffix='.tmp', dir=directory)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as state_file:
            json.dump(
                payload, state_file, sort_keys=True, separators=(',', ':'),
                allow_nan=False)
            state_file.flush()
            os.fsync(state_file.fileno())
        os.replace(temporary, path)
        try:
            directory_fd = os.open(directory, os.O_RDONLY)
        except OSError:
            directory_fd = None
        if directory_fd is not None:
            try:
                os.fsync(directory_fd)
            except OSError:
                pass
            finally:
                os.close(directory_fd)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


class _PublicCountersCollector:
    """Collector which publishes a cumulative, label-reduced view of counters."""

    def __init__(self, base: CollectorRegistry, path: str, state_path: str,
                 config: Dict[str, Tuple[str, ...]], path_lock: Lock) -> None:
        self._base = base
        self._path = path
        self._state_path = state_path
        self._config = config
        self._path_lock = path_lock

    def describe(self) -> Iterable[Metric]:
        # Registration is done explicitly by public_counters(); this only
        # exists so the collector remains a well-behaved Collector.
        return []

    def collect(self) -> List[Metric]:
        with self._path_lock:
            lock_file = None
            try:
                lock_file = _file_lock(self._state_path)
                state = self._load_state()
                metrics = self._collect_source_metrics()
                output = self._apply(metrics, state)
                self._save_state(state)
                return output
            except PublicCountersError:
                raise
            except OSError as error:
                raise PublicCountersError(str(error)) from error
            finally:
                if lock_file is not None:
                    _unlock_file(lock_file)

    def _collect_source_metrics(self) -> List[Metric]:
        # Take exactly one snapshot of the original registry for this scrape.
        return list(self._base.collect())

    def _empty_state(self) -> dict:
        return {
            'families': {
                family: {'name': None, 'sources': {}}
                for family in self._config
            },
        }

    def _load_state(self) -> dict:
        try:
            with open(self._state_path, 'r', encoding='utf-8') as state_file:
                data = json.load(state_file)
        except FileNotFoundError:
            return self._empty_state()
        except (OSError, ValueError) as error:
            raise PublicCountersError(
                'Cannot read public counter state: {}'.format(error)) from error

        if not isinstance(data, dict) or data.get('version') != _STATE_VERSION:
            raise PublicCountersError('Malformed public counter state')
        stored_config = _decode_config(data.get('config'))
        if not _configs_equal(stored_config, self._config):
            raise PublicCountersError(
                'Public counter configuration changed for {}'.format(self._path))
        families_data = data.get('families', {})
        if not isinstance(families_data, dict):
            raise PublicCountersError('Malformed public counter state')

        state = self._empty_state()
        for family, family_data in families_data.items():
            if family not in self._config:
                # Left behind by another configuration; never publish it.
                continue
            if not isinstance(family_data, dict):
                raise PublicCountersError('Malformed public counter state')
            name = family_data.get('name')
            if name is not None and not isinstance(name, str):
                raise PublicCountersError('Malformed public counter state')
            sources = family_data.get('sources', [])
            if not isinstance(sources, list):
                raise PublicCountersError('Malformed public counter state')
            entries = state['families'][family]['sources']
            state['families'][family]['name'] = name
            for source in sources:
                if not isinstance(source, dict):
                    raise PublicCountersError('Malformed public counter state')
                labels = _validate_labels(
                    source.get('labels'), 'state entry')
                key = _label_key(labels)
                if key in entries:
                    raise PublicCountersError(
                        'Duplicate public counter source in state')
                total = _coerce_reading(source.get('total'), 'state entry')
                last = _coerce_reading(source.get('last'), 'state entry')
                entries[key] = {
                    'labels': labels, 'total': total, 'last': last,
                }
        return state

    def _resolve(self, families: Dict[str, List[Metric]],
                 family: str) -> Tuple[Optional[str], List[Metric]]:
        if family in families:
            return family, families[family]
        if family.endswith('_total'):
            base_name = family[:-6]
            if base_name in families:
                return base_name, families[base_name]
        return None, []

    def _apply(self, metrics: List[Metric], state: dict) -> List[Metric]:
        families: Dict[str, List[Metric]] = {}
        for metric in metrics:
            families.setdefault(metric.name, []).append(metric)

        output: List[Metric] = []
        new_families: Dict[str, dict] = {}

        for family, keep_labels in self._config.items():
            resolved_name, matched = self._resolve(families, family)
            family_state = state['families'][family]
            entries = family_state['sources']

            if matched:
                for metric in matched:
                    if metric.type != 'counter':
                        raise PublicCountersError(
                            'Configured metric family {} is not a Counter'.format(
                                family))
                if resolved_name is not None:
                    family_state['name'] = resolved_name
                seen = set()
                for metric in matched:
                    for detail in metric.samples:
                        if not _is_total_sample(metric, detail.name):
                            continue
                        labels = _validate_labels(detail.labels, family)
                        key = _label_key(labels)
                        if key in seen:
                            raise PublicCountersError(
                                'Duplicate public counter source for {}'.format(
                                    family))
                        seen.add(key)
                        reading = _coerce_reading(detail.value, family)
                        previous = entries.get(key)
                        if previous is None:
                            total = reading
                        elif reading > previous['last']:
                            total = previous['total'] + (reading - previous['last'])
                        elif reading < previous['last']:
                            # The source restarted; the new reading is the delta.
                            total = previous['total'] + reading
                        else:
                            total = previous['total']
                        if not math.isfinite(total):
                            raise PublicCountersError(
                                'Public counter total overflow for {}'.format(family))
                        entries[key] = {
                            'labels': labels, 'total': total, 'last': reading,
                        }

            name = family_state['name']
            if name is None:
                name = family
            if name.endswith('_total'):
                # Metric families are named without the OpenMetrics suffix.
                name = name[:-6]

            merged: Dict[Tuple[Tuple[str, str], ...], float] = {}
            for entry in entries.values():
                retained = {}
                for label in keep_labels:
                    if label not in entry['labels']:
                        raise PublicCountersError(
                            'Missing retained label {} for {}'.format(label, family))
                    retained[label] = entry['labels'][label]
                key = _label_key(retained)
                total = merged.get(key, 0.0) + entry['total']
                if not math.isfinite(total):
                    raise PublicCountersError(
                        'Public counter total overflow for {}'.format(family))
                merged[key] = total

            if entries:
                metric = Metric(name, '', 'counter')
                for key in sorted(merged):
                    metric.add_sample(name + '_total', dict(key), merged[key])
                output.append(metric)
                new_families[family] = {
                    'name': name,
                    'sources': [
                        {
                            'labels': entry['labels'],
                            'total': entry['total'],
                            'last': entry['last'],
                        }
                        for _, entry in sorted(entries.items())
                    ],
                }

        state['families'] = new_families
        return output

    def _save_state(self, state: dict) -> None:
        data = {
            'version': _STATE_VERSION,
            'config': _encoded_config(self._config),
            'families': state['families'],
        }
        _write_state(self._state_path, data)


def _public_names(config: Mapping[str, Sequence[str]]) -> List[str]:
    names = set()
    for family in config:
        candidates = {family}
        if family.endswith('_total'):
            candidates.add(family[:-6])
        for candidate in candidates:
            names.add(candidate)
            names.add(candidate + '_total')
            names.add(candidate + '_created')
    return sorted(names)


def make_public_counters_registry(
        base: CollectorRegistry,
        path,
        keep_labels,
) -> CollectorRegistry:
    """Build the registry returned by CollectorRegistry.public_counters()."""
    config = _normalise_config(keep_labels)
    filesystem_path, state_path = _normalise_path(path)

    with _config_lock:
        existing = _path_configs.get(state_path)
        if existing is not None and not _configs_equal(existing, config):
            raise PublicCountersError(
                'Public counter configuration changed for {}'.format(filesystem_path))
        persisted = _persisted_config(state_path)
        if persisted is not None and not _configs_equal(persisted, config):
            raise PublicCountersError(
                'Public counter configuration changed for {}'.format(filesystem_path))
        _path_configs[state_path] = config
        path_lock = _path_locks.get(state_path)
        if path_lock is None:
            path_lock = Lock()
            _path_locks[state_path] = path_lock

    collector = _PublicCountersCollector(
        base, filesystem_path, state_path, config, path_lock)

    registry = CollectorRegistry()
    names = _public_names(config)
    with registry._lock:
        for name in names:
            registry._names_to_collectors[name] = collector
        registry._collector_to_names[collector] = names
    _register_public_registry(registry)
    return registry
