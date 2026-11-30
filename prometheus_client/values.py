import os
from threading import Lock
import warnings

from .mmap_dict import mmap_key, MmapedDict
from .multiprocess import register_livesum_labelset, verify_active_generation


class MutexValue:
    """A float protected by a mutex."""

    _multiprocess = False

    def __init__(self, typ, metric_name, name, labelnames, labelvalues, **kwargs):
        self._value = 0.0
        self._exemplar = None
        self._lock = Lock()

    def inc(self, amount):
        with self._lock:
            self._value += amount

    def set(self, value):
        with self._lock:
            self._value = value

    def set_exemplar(self, exemplar):
        with self._lock:
            self._exemplar = exemplar

    def get(self):
        with self._lock:
            return self._value

    def get_exemplar(self):
        with self._lock:
            return self._exemplar


def MultiProcessValue(process_identifier=os.getpid):
    """Returns a MmapedValue class based on a process_identifier function.

    The 'process_identifier' function MUST comply with this simple rule:
    when called in simultaneously running processes it MUST return distinct values.

    Using a different function than the default 'os.getpid' is at your own risk.
    """
    files = {}
    values = []
    pid = {'value': process_identifier()}
    # Use a single global lock when in multi-processing mode
    # as we presume this means there is no threading going on.
    # This avoids the need to also have mutexes in __MmapDict.
    lock = Lock()

    class MmapedValue:
        """A float protected by a mutex backed by a per-process mmaped file."""

        _multiprocess = True

        def __init__(self, typ, metric_name, name, labelnames, labelvalues, multiprocess_mode='', max_labelsets=None, process_generation=None, **kwargs):
            if process_generation is not None:
                if isinstance(process_generation, bool) or not isinstance(process_generation, int) \
                        or process_generation <= 0:
                    raise ValueError('process_generation must be a positive integer')
                if max_labelsets is None:
                    raise ValueError(
                        'process_generation can only be used on a Gauge with max_labelsets')
            self._params = (
                typ, metric_name, name, labelnames, labelvalues,
                multiprocess_mode, max_labelsets, process_generation)
            # This deprecation warning can go away in a few releases when removing the compatibility
            if 'prometheus_multiproc_dir' in os.environ and 'PROMETHEUS_MULTIPROC_DIR' not in os.environ:
                os.environ['PROMETHEUS_MULTIPROC_DIR'] = os.environ['prometheus_multiproc_dir']
                warnings.warn("prometheus_multiproc_dir variable has been deprecated in favor of the upper case naming PROMETHEUS_MULTIPROC_DIR", DeprecationWarning)
            with lock:
                self.__check_for_pid_change()
                self.__reset()
                if max_labelsets is not None:
                    # Claim a slot for this labelset before the sample becomes
                    # visible. Raises ValueError if no slot is available.
                    self.__register()
                values.append(self)

        @property
        def _process_generation(self):
            return self._params[7]

        def __reset(self):
            typ, metric_name, name, labelnames, labelvalues, \
                multiprocess_mode, max_labelsets, process_generation = self._params
            if typ == 'gauge':
                file_prefix = typ + '_' + multiprocess_mode
            else:
                file_prefix = typ
            if process_generation is None:
                cache_key = file_prefix
                file_stem = '{}_{}'.format(file_prefix, pid['value'])
            else:
                cache_key = '{}_g{}'.format(file_prefix, process_generation)
                file_stem = '{}_{}_g{}'.format(
                    file_prefix, pid['value'], process_generation)
            if cache_key not in files:
                filename = os.path.join(
                    os.environ.get('PROMETHEUS_MULTIPROC_DIR'),
                    '{}.db'.format(file_stem))

                files[cache_key] = MmapedDict(filename)
            self._file = files[cache_key]
            self._key = mmap_key(metric_name, name, labelnames, labelvalues)
            if max_labelsets is None:
                self._registered = True
                self._value = self._file.read_value(self._key)
            else:
                # Registration is deferred to the first inc/dec/set, so that a
                # fork() alone does not produce samples for the child process.
                self._registered = False
                self._value = 0.0

        def __verify_generation(self):
            # Lock must be held by the caller.
            generation = self._process_generation
            if generation is not None:
                verify_active_generation(
                    os.environ.get('PROMETHEUS_MULTIPROC_DIR'),
                    pid['value'], generation)

        def __register(self):
            # Lock must be held by the caller.
            _, metric_name, _, labelnames, labelvalues, _, max_labelsets, \
                process_generation = self._params

            def before_commit():
                # Materialize the zero-valued sample while the labelsets state
                # lock is held, so an interrupted registration never exposes a
                # slot without its sample.
                self._value = self._file.read_value(self._key)

            register_livesum_labelset(
                os.environ.get('PROMETHEUS_MULTIPROC_DIR'),
                metric_name, labelnames, labelvalues, max_labelsets, pid['value'],
                generation=process_generation, before_commit=before_commit)
            self._registered = True

        def __ensure_registered(self):
            # Lock must be held by the caller.
            if not self._registered:
                self.__register()

        def __check_for_pid_change(self):
            actual_pid = process_identifier()
            if pid['value'] != actual_pid:
                pid['value'] = actual_pid
                # There has been a fork(), reset all the values.
                for f in files.values():
                    f.close()
                files.clear()
                for value in values:
                    value.__reset()

        def inc(self, amount):
            with lock:
                self.__check_for_pid_change()
                self.__verify_generation()
                self.__ensure_registered()
                self._value += amount
                self._file.write_value(self._key, self._value)

        def set(self, value):
            with lock:
                self.__check_for_pid_change()
                self.__verify_generation()
                self.__ensure_registered()
                self._value = value
                self._file.write_value(self._key, self._value)

        def set_exemplar(self, exemplar):
            # TODO: Implement exemplars for multiprocess mode.
            return

        def get(self):
            with lock:
                self.__check_for_pid_change()
                return self._value

        def get_exemplar(self):
            # TODO: Implement exemplars for multiprocess mode.
            return None

        @staticmethod
        def _verify_generation(generation):
            # Raise ValueError unless the process is active at this generation.
            verify_active_generation(
                os.environ.get('PROMETHEUS_MULTIPROC_DIR'),
                process_identifier(), generation)

    return MmapedValue


def verify_process_generation(generation):
    """Raise ValueError unless the current process is enabled at generation."""
    verifier = getattr(ValueClass, '_verify_generation', None)
    if verifier is None:
        raise ValueError('process_generation requires multiprocess mode')
    verifier(generation)


def get_value_class():
    # Should we enable multi-process mode?
    # This needs to be chosen before the first metric is constructed,
    # and as that may be in some arbitrary library the user/admin has
    # no control over we use an environment variable.
    if 'prometheus_multiproc_dir' in os.environ or 'PROMETHEUS_MULTIPROC_DIR' in os.environ:
        return MultiProcessValue()
    else:
        return MutexValue


ValueClass = get_value_class()
