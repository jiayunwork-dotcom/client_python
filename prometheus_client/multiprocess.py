from collections import defaultdict
from contextlib import contextmanager
import glob
import json
import os
import tempfile
from typing import Any, Callable, Dict, Iterator, Optional, Sequence, Set, Tuple
import warnings

from .metrics_core import Metric
from .mmap_dict import MmapedDict
from .samples import Sample
from .utils import floatToGoString

try:  # Python3
    FileNotFoundError
except NameError:  # Python >= 2.5
    FileNotFoundError = IOError

MP_METRIC_HELP = 'Multiprocess metric'

# File, inside the multiprocess directory, tracking which labelsets of
# livesum gauges with a max_labelsets limit are in use, by which pids and
# process generations, and which generation of each pid is active.
_LABELSETS_STATE_FILE = 'gauge_livesum_labelsets.json'
_LABELSETS_LOCK_FILE = 'gauge_livesum_labelsets.lock'

# Samples of a generation-aware limited gauge live in
# gauge_livesum_<pid>_g<generation>.db, next to the legacy
# gauge_livesum_<pid>.db used by gauges without a process_generation.
_GAUGE_FILE_GENERATION_MARKER = '_g'

# A label used only inside the collector to carry a sample's generation
# through merging. It is removed again before the sample is exposed.
_GENERATION_LABEL = '__process_generation__'


def _labelsets_state_path(path: str) -> str:
    return os.path.join(path, _LABELSETS_STATE_FILE)


def _labelsets_lock_path(path: str) -> str:
    return os.path.join(path, _LABELSETS_LOCK_FILE)


def _labelset_key(labelnames: Sequence[str], labelvalues: Sequence[str]) -> str:
    """Canonical key identifying one labelset, independent of label order."""
    return json.dumps(dict(zip(labelnames, labelvalues)), sort_keys=True)


def _positive_int(value: Any, name: str) -> int:
    """Validate a pid or generation style identifier.

    Booleans are not integers for the purpose of this check.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError('{} must be a positive integer'.format(name))
    return value


def _resolve_path(path: Optional[str]) -> str:
    if path is None:
        path = os.environ.get(
            'PROMETHEUS_MULTIPROC_DIR',
            os.environ.get('prometheus_multiproc_dir'))
    if not path or not os.path.isdir(path):
        raise ValueError('PROMETHEUS_MULTIPROC_DIR is not set or not a directory')
    return path


@contextmanager
def _labelsets_locked(path: str, required: bool = True, shared: bool = False) -> Iterator[None]:
    """Serialize read-modify-write cycles of the labelsets state file.

    Writers take an exclusive lock for the whole read-modify-write cycle, so
    the state file only ever moves atomically from one complete state to the
    next. Readers that want a point-in-time snapshot of both the state and the
    sample files take a shared lock, so they never observe a writer halfway
    through switching generations or deleting a dead process's data.
    """
    try:
        import fcntl
    except ImportError:  # pragma: no cover (Windows)
        if required:
            raise ValueError('max_labelsets is not supported on this platform')
        yield
        return
    fd = os.open(_labelsets_lock_path(path), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _read_labelsets_state(path: str) -> Dict[str, Any]:
    try:
        with open(_labelsets_state_path(path)) as f:
            return json.load(f)  # type: ignore[no-any-return]
    except FileNotFoundError:
        return {}


def _write_labelsets_state(path: str, state: Dict[str, Any]) -> None:
    """Atomically replace the state file. The lock must be held by the caller."""
    fd, tmp_path = tempfile.mkstemp(dir=path, prefix='.gauge_livesum_labelsets_', suffix='.tmp')
    try:
        with os.fdopen(fd, 'w') as f:
            json.dump(state, f)
        os.replace(tmp_path, _labelsets_state_path(path))
    except Exception:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise


def _state_mode(state: Dict[str, Any]) -> Optional[str]:
    """Return the directory-wide mode, or None for a directory with no state."""
    if not state:
        return None
    return state.get('mode', 'legacy')  # type: ignore[no-any-return]


def _entry_mode(entry: Dict[str, Any]) -> str:
    return entry.get('mode', 'legacy')  # type: ignore[no-any-return]


def _normalise_holder(holder: Any) -> list:
    if isinstance(holder, (list, tuple)):
        return [str(holder[0]), int(holder[1])]
    # States written before generations existed stored bare pid strings.
    return [str(holder), 0]


def _normalise_holders(labelsets: Dict[str, Any]) -> bool:
    """Rewrite holders to [pid, generation] pairs. Returns True if changed."""
    changed = False
    for key, holders in labelsets.items():
        normalised = [_normalise_holder(h) for h in holders]
        if normalised != holders:
            labelsets[key] = normalised
            changed = True
    return changed


def _active_generations(state: Dict[str, Any]) -> Set[Tuple[str, int]]:
    """The (pid, generation) pairs that are currently enabled."""
    active = set()
    for pid, record in state.get('processes', {}).items():
        if record.get('retired'):
            continue
        active.add((str(pid), int(record['generation'])))
    return active


def _process_is_active(state: Dict[str, Any], pid: str, generation: int) -> bool:
    record = state.get('processes', {}).get(pid)
    return bool(
        record is not None
        and int(record.get('generation', 0)) == generation
        and not record.get('retired'))


def _live_labelsets_from_state(state: Dict[str, Any]) -> Dict[str, Set[str]]:
    """Point-in-time snapshot of {metric_name: set of live labelset keys}.

    A labelled labelset is live when at least one process generation holding
    it is still enabled. For legacy (no generation) metrics every recorded
    holder counts, exactly as before.
    """
    active = _active_generations(state)
    live: Dict[str, Set[str]] = {}
    for metric_name, entry in state.get('metrics', {}).items():
        keys: Set[str] = set()
        mode = _entry_mode(entry)
        for key, holders in entry.get('labelsets', {}).items():
            for holder in holders:
                pid, generation = _normalise_holder(holder)
                if mode == 'generation' and (pid, generation) not in active:
                    continue
                keys.add(key)
                break
        live[metric_name] = keys
    return live


def _remove_generation_holders(state: Dict[str, Any], pid: str, generation: int) -> bool:
    """Drop one (pid, generation) from every labelset. Returns True if changed."""
    changed = False
    for entry in state.get('metrics', {}).values():
        labelsets = entry.get('labelsets', {})
        for key in list(labelsets):
            holders = [_normalise_holder(h) for h in labelsets[key]]
            remaining = [
                h for h in holders if not (h[0] == pid and h[1] == generation)]
            if len(remaining) != len(holders):
                changed = True
                if remaining:
                    labelsets[key] = remaining
                else:
                    del labelsets[key]
            elif holders != labelsets[key]:
                labelsets[key] = holders
                changed = True
    return changed


def _generation_file_pattern(path: str, pid: Any, generation: int) -> str:
    return os.path.join(
        path, 'gauge_*_{}{}{}.db'.format(
            pid, _GAUGE_FILE_GENERATION_MARKER, generation))


def _delete_generation_files(path: str, pid: Any, generation: int) -> None:
    for f in glob.glob(_generation_file_pattern(path, pid, generation)):
        try:
            os.remove(f)
        except FileNotFoundError:
            pass


def _live_livesum_labelsets(path: str) -> Dict[str, Set[str]]:
    """Point-in-time snapshot of {metric_name: set of labelset keys} in use."""
    return _live_labelsets_from_state(_read_labelsets_state(path))


def activate_process(pid: Any, generation: Any, path: Optional[str] = None) -> None:
    """Enable a process generation for the limited gauges in a directory.

    ``pid`` and ``generation`` must be positive integers; booleans are not
    accepted. ``path`` defaults to the current multiprocess directory.

    Enabling the currently active generation again is idempotent and keeps
    any data. Enabling a larger generation retires the previous generation of
    that pid: its samples and its labelset slots are removed together. A
    smaller generation, or a generation that has already been retired by
    ``mark_process_dead``, raises ``ValueError``. This state is persisted in
    the directory, so reopening the directory gives the same answer.
    """
    pid_value = _positive_int(pid, 'pid')
    generation_value = _positive_int(generation, 'generation')
    path = _resolve_path(path)
    retired_files = []
    with _labelsets_locked(path):
        state = _read_labelsets_state(path)
        mode = _state_mode(state)
        if mode is None:
            state = {'mode': 'generation', 'processes': {}, 'metrics': {}}
            mode = 'generation'
        elif mode == 'legacy':
            if state.get('metrics'):
                raise ValueError(
                    'cannot enable process generations in a directory that '
                    'already uses limited gauges without process_generation')
            state['mode'] = 'generation'
        processes = state.setdefault('processes', {})
        key = str(pid_value)
        record = processes.get(key)
        changed = True
        if record is None:
            processes[key] = {'generation': generation_value, 'retired': False}
        else:
            current = int(record.get('generation', 0))
            retired = bool(record.get('retired', False))
            if generation_value < current:
                raise ValueError(
                    'generation {} is older than the active generation {} '
                    'of pid {}'.format(generation_value, current, pid_value))
            if generation_value == current:
                if retired:
                    raise ValueError(
                        'generation {} of pid {} has already been retired'.format(
                            generation_value, pid_value))
                # Re-enabling the current generation keeps all data.
                changed = False
            else:
                # The old generation's samples and slots retire together.
                _remove_generation_holders(state, key, current)
                retired_files.append((pid_value, current))
                processes[key] = {
                    'generation': generation_value, 'retired': False}
        if changed:
            _write_labelsets_state(path, state)
        # Remove the retired generation's samples while the lock is still
        # held, so a collector (which takes a shared lock) can never see the
        # new state with the old samples, or vice versa.
        for retired_pid, retired_generation in retired_files:
            _delete_generation_files(path, retired_pid, retired_generation)


def verify_active_generation(path: str, pid: Any, generation: int) -> None:
    """Raise ValueError unless pid is enabled at generation in this directory."""
    state = _read_labelsets_state(path)
    if _state_mode(state) != 'generation' \
            or not _process_is_active(state, str(pid), int(generation)):
        raise ValueError(
            'pid {} is not active at generation {}'.format(pid, generation))


def register_livesum_labelset(path: str, metric_name: str, labelnames: Sequence[str],
                              labelvalues: Sequence[str], max_labelsets: int,
                              pid: Any, generation: Optional[int] = None,
                              before_commit: Optional[Callable[[], None]] = None) -> None:
    """Claim a slot for a labelset of a livesum gauge with max_labelsets set.

    Processes sharing a multiprocess directory and a full metric name must use
    the same labelnames, max_labelsets and mode. A labelset already in use
    only takes up one slot, no matter how many processes use it. Registration
    is idempotent for a pid (and generation) that already holds the labelset,
    so a process that is restarted with an uncleaned pid keeps its slots.

    When ``generation`` is given, the pid must be active at that generation,
    and only generation-aware registrations are allowed in the directory.
    ``before_commit`` runs while the lock is held, after validation and slot
    claiming but before the new state is made visible. It is used to
    materialize the zero-valued sample first, so an interrupted operation can
    never publish a slot whose sample is missing.

    Raises ValueError if the configuration conflicts with a previous
    registration, the generation is not enabled, or all slots are taken. In
    that case nothing is recorded.
    """
    combo_key = _labelset_key(labelnames, labelvalues)
    pid = str(pid)
    with _labelsets_locked(path):
        state = _read_labelsets_state(path)
        mode = _state_mode(state)
        entry_mode = 'legacy' if generation is None else 'generation'
        if generation is None:
            if mode == 'generation':
                raise ValueError(
                    'limited gauges in this directory use process_generation')
        else:
            generation = int(generation)
            if mode != 'generation':
                raise ValueError(
                    'process_generation requires activate_process() first')
            if not _process_is_active(state, pid, generation):
                raise ValueError(
                    'pid {} is not active at generation {}'.format(
                        pid, generation))
        metrics = state.setdefault('metrics', {})
        entry = metrics.get(metric_name)
        changed = False
        if entry is None:
            entry = {
                'labelnames': sorted(labelnames),
                'max_labelsets': max_labelsets,
                'mode': entry_mode,
                'labelsets': {},
            }
            metrics[metric_name] = entry
            changed = True
        else:
            if _entry_mode(entry) != entry_mode:
                raise ValueError(
                    'Conflicting multiprocess modes for metric ' + metric_name)
            if entry['labelnames'] != sorted(labelnames) or entry['max_labelsets'] != max_labelsets:
                raise ValueError(
                    'Conflicting labelnames or max_labelsets for metric ' + metric_name)
            if _normalise_holders(entry.setdefault('labelsets', {})):
                changed = True
        if mode is None:
            state['mode'] = 'legacy'
            changed = True
        labelsets = entry['labelsets']
        holder = [pid, 0 if generation is None else generation]
        holders = labelsets.get(combo_key)
        if holders is None:
            if len(labelsets) >= max_labelsets:
                raise ValueError(
                    'max_labelsets of {} reached for metric {}'.format(
                        max_labelsets, metric_name))
            labelsets[combo_key] = [holder]
            changed = True
        else:
            holders = [_normalise_holder(h) for h in holders]
            labelsets[combo_key] = holders
            if holder not in holders:
                holders.append(holder)
                changed = True
        # Materialize the zero-valued sample before the slot becomes visible.
        # A crash between the two writes can then leave at most an orphaned
        # sample (filtered out because its labelset is not live), never a slot
        # without a sample, which would leak capacity.
        if before_commit is not None:
            before_commit()
        if changed:
            _write_labelsets_state(path, state)


def _parse_metric_file(filename: str) -> Tuple[str, Optional[str], Optional[str], Optional[int]]:
    """Split a multiprocess file name into (type, gauge mode, pid, generation)."""
    base = os.path.basename(filename)
    if base.endswith('.db'):
        base = base[:-3]
    parts = base.split('_')
    typ = parts[0]
    if typ != 'gauge' or len(parts) < 3:
        return typ, None, None, None
    mode = parts[1]
    rest = '_'.join(parts[2:])
    marker = _GAUGE_FILE_GENERATION_MARKER
    if marker in rest:
        pid_part, generation_part = rest.rsplit(marker, 1)
        if pid_part.isdigit() and generation_part.isdigit():
            return typ, mode, pid_part, int(generation_part)
    if rest.isdigit():
        return typ, mode, rest, None
    return typ, mode, None, None


class MultiProcessCollector:
    """Collector for files for multi-process mode."""

    def __init__(self, registry, path=None):
        if path is None:
            # This deprecation warning can go away in a few releases when removing the compatibility
            if 'prometheus_multiproc_dir' in os.environ and 'PROMETHEUS_MULTIPROC_DIR' not in os.environ:
                os.environ['PROMETHEUS_MULTIPROC_DIR'] = os.environ['prometheus_multiproc_dir']
                warnings.warn("prometheus_multiproc_dir variable has been deprecated in favor of the upper case naming PROMETHEUS_MULTIPROC_DIR", DeprecationWarning)
            path = os.environ.get('PROMETHEUS_MULTIPROC_DIR')
        if not path or not os.path.isdir(path):
            raise ValueError('env PROMETHEUS_MULTIPROC_DIR is not set or not a directory')
        self._path = path
        if registry:
            registry.register(self)

    @staticmethod
    def merge(files, accumulate=True, live_labelsets=None, active_generations=None):
        """Merge metrics from given mmap files.

        By default, histograms are accumulated, as per prometheus wire format.
        But if writing the merged data back to mmap files, use
        accumulate=False to avoid compound accumulation.

        live_labelsets, if given, maps metric names to the set of labelset
        keys that were alive at the point the snapshot was taken. Samples of
        those metrics for other labelsets are dropped, so that one merge never
        combines labelsets that never coexisted.

        active_generations, if given, is the set of (pid, generation) pairs
        that were enabled at the same point in time. Samples of a retired
        generation are dropped.
        """
        metrics = MultiProcessCollector._read_metrics(files)
        return MultiProcessCollector._accumulate_metrics(
            metrics, accumulate, live_labelsets, active_generations)

    @staticmethod
    def _read_metrics(files):
        metrics = {}
        key_cache = {}

        def _parse_key(key):
            val = key_cache.get(key)
            if not val:
                metric_name, name, labels = json.loads(key)
                labels_key = tuple(sorted(labels.items()))
                val = key_cache[key] = (metric_name, name, labels, labels_key)
            return val

        for f in files:
            typ, mode, pid, generation = _parse_metric_file(f)
            try:
                # A file can be created (and be empty or headerless) between
                # the glob of collect and now, when a registration races with
                # the collection. Such a file holds no values yet.
                if os.path.getsize(f) < 8:
                    continue
                file_values = list(MmapedDict.read_all_values_from_file(f))
            except FileNotFoundError:
                if typ == 'gauge' and mode in ('liveall', 'livesum'):
                    # Those files can disappear between the glob of collect
                    # and now (via a mark_process_dead call) so don't fail if
                    # the file is missing
                    continue
                raise
            for key, value, _ in file_values:
                metric_name, name, labels, labels_key = _parse_key(key)

                metric = metrics.get(metric_name)
                if metric is None:
                    metric = Metric(metric_name, MP_METRIC_HELP, typ)
                    metrics[metric_name] = metric

                if typ == 'gauge':
                    metric._multiprocess_mode = mode
                    sample_labels = labels_key
                    if generation is not None:
                        sample_labels = sample_labels + (
                            (_GENERATION_LABEL, str(generation)),)
                    metric.add_sample(name, sample_labels + (('pid', pid),), value)
                else:
                    # The duplicates and labels are fixed in the next for.
                    metric.add_sample(name, labels_key, value)
        return metrics

    @staticmethod
    def _accumulate_metrics(metrics, accumulate, live_labelsets=None, active_generations=None):
        for metric in metrics.values():
            samples = defaultdict(float)
            buckets = defaultdict(lambda: defaultdict(float))
            samples_setdefault = samples.setdefault
            live = live_labelsets.get(metric.name) if live_labelsets else None
            for s in metric.samples:
                name, labels, value, timestamp, exemplar = s
                if metric.type == 'gauge':
                    label_map = dict(labels)
                    generation = label_map.get(_GENERATION_LABEL)
                    if generation is not None and active_generations is not None:
                        if (label_map.get('pid'), int(generation)) not in active_generations:
                            # The generation was retired before this snapshot.
                            continue
                    without_pid_key = (name, tuple(
                        l for l in labels
                        if l[0] != 'pid' and l[0] != _GENERATION_LABEL))
                    if metric._multiprocess_mode == 'min':
                        current = samples_setdefault(without_pid_key, value)
                        if value < current:
                            samples[without_pid_key] = value
                    elif metric._multiprocess_mode == 'max':
                        current = samples_setdefault(without_pid_key, value)
                        if value > current:
                            samples[without_pid_key] = value
                    elif metric._multiprocess_mode == 'livesum':
                        if live is not None and \
                                json.dumps(dict(without_pid_key[1]), sort_keys=True) not in live:
                            # The labelset was not registered when the snapshot
                            # was taken, so it must not be reported now.
                            continue
                        samples[without_pid_key] += value
                    else:  # all/liveall
                        visible_labels = tuple(
                            l for l in labels if l[0] != _GENERATION_LABEL)
                        samples[(name, visible_labels)] = value

                elif metric.type == 'histogram':
                    # A for loop with early exit is faster than a genexpr
                    # or a listcomp that ends up building unnecessary things
                    for l in labels:
                        if l[0] == 'le':
                            bucket_value = float(l[1])
                            # _bucket
                            without_le = tuple(l for l in labels if l[0] != 'le')
                            buckets[without_le][bucket_value] += value
                            break
                    else:  # did not find the `le` key
                        # _sum/_count
                        samples[(name, labels)] += value
                else:
                    # Counter and Summary.
                    samples[(name, labels)] += value

            # Accumulate bucket values.
            if metric.type == 'histogram':
                for labels, values in buckets.items():
                    acc = 0.0
                    for bucket, value in sorted(values.items()):
                        sample_key = (
                            metric.name + '_bucket',
                            labels + (('le', floatToGoString(bucket)),),
                        )
                        if accumulate:
                            acc += value
                            samples[sample_key] = acc
                        else:
                            samples[sample_key] = value
                    if accumulate:
                        samples[(metric.name + '_count', labels)] = acc

            # Convert to correct sample format.
            metric.samples = [Sample(name_, dict(labels), value) for (name_, labels), value in samples.items()]
        return metrics.values()

    def collect(self):
        # Take a single snapshot of the labelsets state and the sample files,
        # so that one collection never lists labelsets or generations that
        # never coexisted, even if a registration, generation switch or
        # mark_process_dead call races with it. Only limited gauges use the
        # lock; without them there is nothing to coordinate and no lock file
        # is created.
        if os.path.exists(_labelsets_state_path(self._path)):
            with _labelsets_locked(self._path, required=False, shared=True):
                state = _read_labelsets_state(self._path)
                files = glob.glob(os.path.join(self._path, '*.db'))
                metrics = self._read_metrics(files)
                live_labelsets = _live_labelsets_from_state(state)
                active_generations = _active_generations(state)
        else:
            files = glob.glob(os.path.join(self._path, '*.db'))
            metrics = self._read_metrics(files)
            live_labelsets = None
            active_generations = None
        return self._accumulate_metrics(
            metrics, True, live_labelsets, active_generations)


def mark_process_dead(pid, path=None, generation=None):
    """Do bookkeeping for when one process dies in a multi-process setup.

    With ``generation``, only the currently enabled generation of that pid is
    retired; any other exit notification has no effect. Its samples and
    labelset slots are removed together. Without ``generation`` only legacy
    (generation-less) data is cleaned up, so a late exit notification cannot
    delete samples of a newer generation that reused the pid.
    """
    if generation is not None:
        generation = _positive_int(generation, 'generation')
        # A generation-scoped exit needs a real directory to look up state.
        path = _resolve_path(path)
    elif path is None:
        path = os.environ.get(
            'PROMETHEUS_MULTIPROC_DIR',
            os.environ.get('prometheus_multiproc_dir'))
    if generation is None:
        # Legacy cleanup. Generation-aware samples and slots are untouched, so
        # a late exit notification cannot delete a newer generation's data.
        if not path or not os.path.isdir(path):
            return
        with _labelsets_locked(path, required=False):
            for f in glob.glob(os.path.join(path, f'gauge_livesum_{pid}.db')):
                try:
                    os.remove(f)
                except FileNotFoundError:
                    pass
            for f in glob.glob(os.path.join(path, f'gauge_liveall_{pid}.db')):
                try:
                    os.remove(f)
                except FileNotFoundError:
                    pass
            state = _read_labelsets_state(path)
            if _remove_generation_holders(state, str(pid), 0):
                _write_labelsets_state(path, state)
        return
    with _labelsets_locked(path):
        state = _read_labelsets_state(path)
        if _state_mode(state) != 'generation':
            return
        record = state.get('processes', {}).get(str(pid))
        if record is None or int(record.get('generation', 0)) != generation \
                or record.get('retired'):
            return
        record['retired'] = True
        _remove_generation_holders(state, str(pid), generation)
        _write_labelsets_state(path, state)
        # Delete the samples before releasing the lock, so collection sees the
        # retirement as one complete step.
        _delete_generation_files(path, pid, generation)
    return
