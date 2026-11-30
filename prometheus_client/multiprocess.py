from collections import defaultdict
from contextlib import contextmanager
import glob
import json
import os
import tempfile
from typing import Any, Dict, Iterator, Sequence, Set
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
# livesum gauges with a max_labelsets limit are in use, and by which pids.
_LABELSETS_STATE_FILE = 'gauge_livesum_labelsets.json'
_LABELSETS_LOCK_FILE = 'gauge_livesum_labelsets.lock'


def _labelsets_state_path(path: str) -> str:
    return os.path.join(path, _LABELSETS_STATE_FILE)


def _labelsets_lock_path(path: str) -> str:
    return os.path.join(path, _LABELSETS_LOCK_FILE)


def _labelset_key(labelnames: Sequence[str], labelvalues: Sequence[str]) -> str:
    """Canonical key identifying one labelset, independent of label order."""
    return json.dumps(dict(zip(labelnames, labelvalues)), sort_keys=True)


@contextmanager
def _labelsets_locked(path: str) -> Iterator[None]:
    """Serialize read-modify-write cycles of the labelsets state file.

    The lock is only held by writers; readers rely on the state file being
    replaced atomically.
    """
    try:
        import fcntl
    except ImportError:  # pragma: no cover (Windows)
        raise ValueError('max_labelsets is not supported on this platform')
    fd = os.open(_labelsets_lock_path(path), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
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


def register_livesum_labelset(path: str, metric_name: str, labelnames: Sequence[str],
                              labelvalues: Sequence[str], max_labelsets: int, pid: Any) -> None:
    """Claim a slot for a labelset of a livesum gauge with max_labelsets set.

    Processes sharing a multiprocess directory and a full metric name must use
    the same labelnames and max_labelsets. A labelset already in use only takes
    up one slot, no matter how many processes use it. Registration is
    idempotent for a pid that already holds the labelset, so a process that is
    restarted with an uncleaned pid keeps its slots.

    Raises ValueError if the configuration conflicts with a previous
    registration or if all slots are taken. In that case nothing is recorded.
    """
    combo_key = _labelset_key(labelnames, labelvalues)
    pid = str(pid)
    with _labelsets_locked(path):
        state = _read_labelsets_state(path)
        metrics = state.setdefault('metrics', {})
        entry = metrics.get(metric_name)
        if entry is None:
            entry = {
                'labelnames': sorted(labelnames),
                'max_labelsets': max_labelsets,
                'labelsets': {},
            }
            metrics[metric_name] = entry
        elif entry['labelnames'] != sorted(labelnames) or entry['max_labelsets'] != max_labelsets:
            raise ValueError(
                'Conflicting labelnames or max_labelsets for metric ' + metric_name)
        labelsets = entry['labelsets']
        holders = labelsets.get(combo_key)
        if holders is None:
            if len(labelsets) >= max_labelsets:
                raise ValueError(
                    'max_labelsets of {} reached for metric {}'.format(max_labelsets, metric_name))
            labelsets[combo_key] = [pid]
            _write_labelsets_state(path, state)
        elif pid not in holders:
            holders.append(pid)
            _write_labelsets_state(path, state)
        # Else this pid already holds the labelset, nothing to do.


def _release_livesum_labelsets(path: str, pid: Any) -> None:
    """Drop a dead process's holds, freeing labelsets no other process uses."""
    pid = str(pid)
    if not os.path.exists(_labelsets_state_path(path)):
        return
    with _labelsets_locked(path):
        state = _read_labelsets_state(path)
        metrics = state.get('metrics', {})
        changed = False
        for entry in metrics.values():
            labelsets = entry.get('labelsets', {})
            for combo_key in list(labelsets):
                holders = labelsets[combo_key]
                if pid in holders:
                    holders.remove(pid)
                    changed = True
                    if not holders:
                        del labelsets[combo_key]
        if changed:
            _write_labelsets_state(path, state)


def _live_livesum_labelsets(path: str) -> Dict[str, Set[str]]:
    """Point-in-time snapshot of {metric_name: set of labelset keys} in use."""
    state = _read_labelsets_state(path)
    return {
        metric_name: set(entry.get('labelsets', ()))
        for metric_name, entry in state.get('metrics', {}).items()
    }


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
    def merge(files, accumulate=True, live_labelsets=None):
        """Merge metrics from given mmap files.

        By default, histograms are accumulated, as per prometheus wire format.
        But if writing the merged data back to mmap files, use
        accumulate=False to avoid compound accumulation.

        live_labelsets, if given, maps metric names to the set of labelset
        keys that were alive at the point the snapshot was taken. Samples of
        those metrics for other labelsets are dropped, so that one merge never
        combines labelsets that never coexisted.
        """
        metrics = MultiProcessCollector._read_metrics(files)
        return MultiProcessCollector._accumulate_metrics(metrics, accumulate, live_labelsets)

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
            parts = os.path.basename(f).split('_')
            typ = parts[0]
            try:
                file_values = MmapedDict.read_all_values_from_file(f)
            except FileNotFoundError:
                if typ == 'gauge' and parts[1] in ('liveall', 'livesum'):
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
                    pid = parts[2][:-3]
                    metric._multiprocess_mode = parts[1]
                    metric.add_sample(name, labels_key + (('pid', pid),), value)
                else:
                    # The duplicates and labels are fixed in the next for.
                    metric.add_sample(name, labels_key, value)
        return metrics

    @staticmethod
    def _accumulate_metrics(metrics, accumulate, live_labelsets=None):
        for metric in metrics.values():
            samples = defaultdict(float)
            buckets = defaultdict(lambda: defaultdict(float))
            samples_setdefault = samples.setdefault
            live = live_labelsets.get(metric.name) if live_labelsets else None
            for s in metric.samples:
                name, labels, value, timestamp, exemplar = s
                if metric.type == 'gauge':
                    without_pid_key = (name, tuple(l for l in labels if l[0] != 'pid'))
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
                        samples[(name, labels)] = value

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
        # Take a single snapshot of the live labelsets of limited gauges, so
        # that one collection never lists labelsets that never coexisted, even
        # if a registration races with a mark_process_dead call.
        live_labelsets = _live_livesum_labelsets(self._path)
        files = glob.glob(os.path.join(self._path, '*.db'))
        return self.merge(files, accumulate=True, live_labelsets=live_labelsets)


def mark_process_dead(pid, path=None):
    """Do bookkeeping for when one process dies in a multi-process setup."""
    if path is None:
        path = os.environ.get('PROMETHEUS_MULTIPROC_DIR', os.environ.get('prometheus_multiproc_dir'))
    for f in glob.glob(os.path.join(path, f'gauge_livesum_{pid}.db')):
        os.remove(f)
    for f in glob.glob(os.path.join(path, f'gauge_liveall_{pid}.db')):
        os.remove(f)
    # Release the process's holds on limited livesum labelsets. Labelsets
    # still used by other processes keep their slots. This is idempotent, so
    # the same exit may be reported more than once before the pid is reused.
    _release_livesum_labelsets(path, pid)
