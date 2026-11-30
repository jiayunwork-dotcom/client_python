import gc
import glob
import os
import shutil
import tempfile
import unittest
import warnings

from prometheus_client import mmap_dict, values
from prometheus_client.core import (
    CollectorRegistry, Counter, Gauge, Histogram, Sample, Summary,
)
from prometheus_client.multiprocess import (
    _live_livesum_labelsets, mark_process_dead, MultiProcessCollector,
)
from prometheus_client.values import (
    get_value_class, MultiProcessValue, MutexValue,
)


class TestMultiProcessDeprecation(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp()

    def tearDown(self):
        os.environ.pop('prometheus_multiproc_dir', None)
        os.environ.pop('PROMETHEUS_MULTIPROC_DIR', None)
        values.ValueClass = MutexValue
        shutil.rmtree(self.tempdir)

    def test_deprecation_warning(self):
        # Collect cyclic garbage (e.g. mmap files of earlier tests) now, so
        # that a GC during this test does not record stray ResourceWarnings.
        gc.collect()
        os.environ['prometheus_multiproc_dir'] = self.tempdir
        with warnings.catch_warnings(record=True) as w:
            values.ValueClass = get_value_class()
            registry = CollectorRegistry()
            collector = MultiProcessCollector(registry)
            Counter('c', 'help', registry=None)

            assert os.environ['PROMETHEUS_MULTIPROC_DIR'] == self.tempdir
            assert len(w) == 1
            assert issubclass(w[-1].category, DeprecationWarning)
            assert "PROMETHEUS_MULTIPROC_DIR" in str(w[-1].message)

    def test_mark_process_dead_respects_lowercase(self):
        os.environ['prometheus_multiproc_dir'] = self.tempdir
        # Just test that this does not raise with a lowercase env var. The
        # logic is tested elsewhere.
        mark_process_dead(123)


class TestMultiProcess(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp()
        os.environ['PROMETHEUS_MULTIPROC_DIR'] = self.tempdir
        values.ValueClass = MultiProcessValue(lambda: 123)
        self.registry = CollectorRegistry()
        self.collector = MultiProcessCollector(self.registry)

    @property
    def _value_class(self):
        return

    def tearDown(self):
        del os.environ['PROMETHEUS_MULTIPROC_DIR']
        shutil.rmtree(self.tempdir)
        values.ValueClass = MutexValue

    def test_counter_adds(self):
        c1 = Counter('c', 'help', registry=None)
        values.ValueClass = MultiProcessValue(lambda: 456)
        c2 = Counter('c', 'help', registry=None)
        self.assertEqual(0, self.registry.get_sample_value('c_total'))
        c1.inc(1)
        c2.inc(2)
        self.assertEqual(3, self.registry.get_sample_value('c_total'))

    def test_summary_adds(self):
        s1 = Summary('s', 'help', registry=None)
        values.ValueClass = MultiProcessValue(lambda: 456)
        s2 = Summary('s', 'help', registry=None)
        self.assertEqual(0, self.registry.get_sample_value('s_count'))
        self.assertEqual(0, self.registry.get_sample_value('s_sum'))
        s1.observe(1)
        s2.observe(2)
        self.assertEqual(2, self.registry.get_sample_value('s_count'))
        self.assertEqual(3, self.registry.get_sample_value('s_sum'))

    def test_histogram_adds(self):
        h1 = Histogram('h', 'help', registry=None)
        values.ValueClass = MultiProcessValue(lambda: 456)
        h2 = Histogram('h', 'help', registry=None)
        self.assertEqual(0, self.registry.get_sample_value('h_count'))
        self.assertEqual(0, self.registry.get_sample_value('h_sum'))
        self.assertEqual(0, self.registry.get_sample_value('h_bucket', {'le': '5.0'}))
        h1.observe(1)
        h2.observe(2)
        self.assertEqual(2, self.registry.get_sample_value('h_count'))
        self.assertEqual(3, self.registry.get_sample_value('h_sum'))
        self.assertEqual(2, self.registry.get_sample_value('h_bucket', {'le': '5.0'}))

    def test_gauge_all(self):
        g1 = Gauge('g', 'help', registry=None)
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = Gauge('g', 'help', registry=None)
        self.assertEqual(0, self.registry.get_sample_value('g', {'pid': '123'}))
        self.assertEqual(0, self.registry.get_sample_value('g', {'pid': '456'}))
        g1.set(1)
        g2.set(2)
        mark_process_dead(123)
        self.assertEqual(1, self.registry.get_sample_value('g', {'pid': '123'}))
        self.assertEqual(2, self.registry.get_sample_value('g', {'pid': '456'}))

    def test_gauge_liveall(self):
        g1 = Gauge('g', 'help', registry=None, multiprocess_mode='liveall')
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = Gauge('g', 'help', registry=None, multiprocess_mode='liveall')
        self.assertEqual(0, self.registry.get_sample_value('g', {'pid': '123'}))
        self.assertEqual(0, self.registry.get_sample_value('g', {'pid': '456'}))
        g1.set(1)
        g2.set(2)
        self.assertEqual(1, self.registry.get_sample_value('g', {'pid': '123'}))
        self.assertEqual(2, self.registry.get_sample_value('g', {'pid': '456'}))
        mark_process_dead(123, os.environ['PROMETHEUS_MULTIPROC_DIR'])
        self.assertEqual(None, self.registry.get_sample_value('g', {'pid': '123'}))
        self.assertEqual(2, self.registry.get_sample_value('g', {'pid': '456'}))

    def test_gauge_min(self):
        g1 = Gauge('g', 'help', registry=None, multiprocess_mode='min')
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = Gauge('g', 'help', registry=None, multiprocess_mode='min')
        self.assertEqual(0, self.registry.get_sample_value('g'))
        g1.set(1)
        g2.set(2)
        self.assertEqual(1, self.registry.get_sample_value('g'))

    def test_gauge_max(self):
        g1 = Gauge('g', 'help', registry=None, multiprocess_mode='max')
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = Gauge('g', 'help', registry=None, multiprocess_mode='max')
        self.assertEqual(0, self.registry.get_sample_value('g'))
        g1.set(1)
        g2.set(2)
        self.assertEqual(2, self.registry.get_sample_value('g'))

    def test_gauge_livesum(self):
        g1 = Gauge('g', 'help', registry=None, multiprocess_mode='livesum')
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = Gauge('g', 'help', registry=None, multiprocess_mode='livesum')
        self.assertEqual(0, self.registry.get_sample_value('g'))
        g1.set(1)
        g2.set(2)
        self.assertEqual(3, self.registry.get_sample_value('g'))
        mark_process_dead(123, os.environ['PROMETHEUS_MULTIPROC_DIR'])
        self.assertEqual(2, self.registry.get_sample_value('g'))

    def test_namespace_subsystem(self):
        c1 = Counter('c', 'help', registry=None, namespace='ns', subsystem='ss')
        c1.inc(1)
        self.assertEqual(1, self.registry.get_sample_value('ns_ss_c_total'))

    def test_counter_across_forks(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)
        c1 = Counter('c', 'help', registry=None)
        self.assertEqual(0, self.registry.get_sample_value('c_total'))
        c1.inc(1)
        c1.inc(1)
        pid = 1
        c1.inc(1)
        self.assertEqual(3, self.registry.get_sample_value('c_total'))
        self.assertEqual(1, c1._value.get())

    def test_initialization_detects_pid_change(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)

        # can not inspect the files cache directly, as it's a closure, so we
        # check for the actual files themselves
        def files():
            fs = os.listdir(os.environ['PROMETHEUS_MULTIPROC_DIR'])
            fs.sort()
            return fs

        c1 = Counter('c1', 'c1', registry=None)
        self.assertEqual(files(), ['counter_0.db'])
        c2 = Counter('c2', 'c2', registry=None)
        self.assertEqual(files(), ['counter_0.db'])
        pid = 1
        c3 = Counter('c3', 'c3', registry=None)
        self.assertEqual(files(), ['counter_0.db', 'counter_1.db'])

    def test_collect(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)
        labels = {i: i for i in 'abcd'}

        def add_label(key, value):
            l = labels.copy()
            l[key] = value
            return l

        c = Counter('c', 'help', labelnames=labels.keys(), registry=None)
        g = Gauge('g', 'help', labelnames=labels.keys(), registry=None)
        h = Histogram('h', 'help', labelnames=labels.keys(), registry=None)

        c.labels(**labels).inc(1)
        g.labels(**labels).set(1)
        h.labels(**labels).observe(1)

        pid = 1

        c.labels(**labels).inc(1)
        g.labels(**labels).set(1)
        h.labels(**labels).observe(5)

        metrics = {m.name: m for m in self.collector.collect()}

        self.assertEqual(
            metrics['c'].samples, [Sample('c_total', labels, 2.0)]
        )
        metrics['g'].samples.sort(key=lambda x: x[1]['pid'])
        self.assertEqual(metrics['g'].samples, [
            Sample('g', add_label('pid', '0'), 1.0),
            Sample('g', add_label('pid', '1'), 1.0),
        ])

        metrics['h'].samples.sort(
            key=lambda x: (x[0], float(x[1].get('le', 0)))
        )
        expected_histogram = [
            Sample('h_bucket', add_label('le', '0.005'), 0.0),
            Sample('h_bucket', add_label('le', '0.01'), 0.0),
            Sample('h_bucket', add_label('le', '0.025'), 0.0),
            Sample('h_bucket', add_label('le', '0.05'), 0.0),
            Sample('h_bucket', add_label('le', '0.075'), 0.0),
            Sample('h_bucket', add_label('le', '0.1'), 0.0),
            Sample('h_bucket', add_label('le', '0.25'), 0.0),
            Sample('h_bucket', add_label('le', '0.5'), 0.0),
            Sample('h_bucket', add_label('le', '0.75'), 0.0),
            Sample('h_bucket', add_label('le', '1.0'), 1.0),
            Sample('h_bucket', add_label('le', '2.5'), 1.0),
            Sample('h_bucket', add_label('le', '5.0'), 2.0),
            Sample('h_bucket', add_label('le', '7.5'), 2.0),
            Sample('h_bucket', add_label('le', '10.0'), 2.0),
            Sample('h_bucket', add_label('le', '+Inf'), 2.0),
            Sample('h_count', labels, 2.0),
            Sample('h_sum', labels, 6.0),
        ]

        self.assertEqual(metrics['h'].samples, expected_histogram)

    def test_merge_no_accumulate(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)
        labels = {i: i for i in 'abcd'}

        def add_label(key, value):
            l = labels.copy()
            l[key] = value
            return l

        h = Histogram('h', 'help', labelnames=labels.keys(), registry=None)
        h.labels(**labels).observe(1)
        pid = 1
        h.labels(**labels).observe(5)

        path = os.path.join(os.environ['PROMETHEUS_MULTIPROC_DIR'], '*.db')
        files = glob.glob(path)
        metrics = {
            m.name: m for m in self.collector.merge(files, accumulate=False)
        }

        metrics['h'].samples.sort(
            key=lambda x: (x[0], float(x[1].get('le', 0)))
        )
        expected_histogram = [
            Sample('h_bucket', add_label('le', '0.005'), 0.0),
            Sample('h_bucket', add_label('le', '0.01'), 0.0),
            Sample('h_bucket', add_label('le', '0.025'), 0.0),
            Sample('h_bucket', add_label('le', '0.05'), 0.0),
            Sample('h_bucket', add_label('le', '0.075'), 0.0),
            Sample('h_bucket', add_label('le', '0.1'), 0.0),
            Sample('h_bucket', add_label('le', '0.25'), 0.0),
            Sample('h_bucket', add_label('le', '0.5'), 0.0),
            Sample('h_bucket', add_label('le', '0.75'), 0.0),
            Sample('h_bucket', add_label('le', '1.0'), 1.0),
            Sample('h_bucket', add_label('le', '2.5'), 0.0),
            Sample('h_bucket', add_label('le', '5.0'), 1.0),
            Sample('h_bucket', add_label('le', '7.5'), 0.0),
            Sample('h_bucket', add_label('le', '10.0'), 0.0),
            Sample('h_bucket', add_label('le', '+Inf'), 0.0),
            Sample('h_sum', labels, 6.0),
        ]

        self.assertEqual(metrics['h'].samples, expected_histogram)

    def test_missing_gauge_file_during_merge(self):
        # These files don't exist, just like if mark_process_dead(9999999) had been
        # called during self.collector.collect(), after the glob found it
        # but before the merge actually happened.
        # This should not raise and return no metrics
        self.assertFalse(self.collector.merge([
            os.path.join(self.tempdir, 'gauge_liveall_9999999.db'),
            os.path.join(self.tempdir, 'gauge_livesum_9999999.db'),
        ]))


class TestMultiProcessGaugeMaxLabelsets(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp()
        os.environ['PROMETHEUS_MULTIPROC_DIR'] = self.tempdir
        values.ValueClass = MultiProcessValue(lambda: 123)
        self.registry = CollectorRegistry()
        self.collector = MultiProcessCollector(self.registry)

    def tearDown(self):
        del os.environ['PROMETHEUS_MULTIPROC_DIR']
        shutil.rmtree(self.tempdir)
        values.ValueClass = MutexValue

    def _gauge(self, name='g', labelnames=('l',), max_labelsets=1):
        return Gauge(name, 'help', labelnames, registry=None,
                     multiprocess_mode='livesum', max_labelsets=max_labelsets)

    def test_rejects_invalid_max_labelsets(self):
        # Booleans are not integers here, and floats are rejected even if integral.
        for bad in ('2', 2.0, 1.5, True, False, -1, -100):
            with self.assertRaises(ValueError):
                Gauge('g', 'help', ['l'], registry=None,
                      multiprocess_mode='livesum', max_labelsets=bad)

    def test_rejects_max_labelsets_without_labelnames(self):
        with self.assertRaises(ValueError):
            Gauge('g', 'help', registry=None,
                  multiprocess_mode='livesum', max_labelsets=2)

    def test_rejects_max_labelsets_for_other_modes(self):
        for mode in ('all', 'liveall', 'min', 'max'):
            with self.assertRaises(ValueError):
                Gauge('g', 'help', ['l'], registry=None,
                      multiprocess_mode=mode, max_labelsets=2)

    def test_rejects_max_labelsets_when_not_multiprocess(self):
        values.ValueClass = MutexValue
        with self.assertRaises(ValueError):
            Gauge('g', 'help', ['l'], registry=None,
                  multiprocess_mode='livesum', max_labelsets=2)

    def test_max_labelsets_none_behaves_as_before(self):
        g1 = Gauge('g', 'help', ['l'], registry=None, multiprocess_mode='livesum')
        g2 = Gauge('h', 'help', ['l'], registry=None,
                   multiprocess_mode='livesum', max_labelsets=None)
        for i in range(5):
            g1.labels(str(i)).set(i)
            g2.labels(str(i)).set(i)
        self.assertEqual(4, self.registry.get_sample_value('g', {'l': '4'}))
        self.assertEqual(4, self.registry.get_sample_value('h', {'l': '4'}))

    def test_max_labelsets_zero_allows_no_labelsets(self):
        g = self._gauge(max_labelsets=0)
        with self.assertRaises(ValueError):
            g.labels('a')

    def test_labels_makes_zero_value_visible(self):
        g = self._gauge()
        g.labels('a')
        self.assertEqual(0, self.registry.get_sample_value('g', {'l': 'a'}))

    def test_limit_enforced(self):
        g = self._gauge()
        g.labels('a').set(5)
        with self.assertRaises(ValueError):
            g.labels('b')
        # No sample was added and the existing value is unchanged.
        self.assertIsNone(self.registry.get_sample_value('g', {'l': 'b'}))
        self.assertEqual(5, self.registry.get_sample_value('g', {'l': 'a'}))
        # Retrying the rejected labelset keeps failing without side effects.
        with self.assertRaises(ValueError):
            g.labels('b')
        # The registered labelset keeps working.
        g.labels('a').inc(2)
        self.assertEqual(7, self.registry.get_sample_value('g', {'l': 'a'}))

    def test_same_labelset_counts_once_across_processes(self):
        g1 = self._gauge()
        g1.labels('a').set(1)
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = self._gauge()
        # The same labelset takes only one slot, even per-process samples.
        g2.labels('a').set(2)
        with self.assertRaises(ValueError):
            g2.labels('b')
        self.assertEqual(3, self.registry.get_sample_value('g', {'l': 'a'}))

    def test_label_values_are_stringified_for_slots(self):
        g = self._gauge()
        g.labels(1).set(1)
        self.assertIs(g.labels(1), g.labels('1'))
        with self.assertRaises(ValueError):
            g.labels(2)

    def test_label_name_order_does_not_matter(self):
        g1 = Gauge('g', 'help', ['a', 'b'], registry=None,
                   multiprocess_mode='livesum', max_labelsets=1)
        g1.labels(a='1', b='2').set(1)
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = Gauge('g', 'help', ['b', 'a'], registry=None,
                   multiprocess_mode='livesum', max_labelsets=1)
        # Same label names and values, so only one slot is used.
        g2.labels(b='2', a='1').set(2)
        with self.assertRaises(ValueError):
            g2.labels(b='3', a='1')
        self.assertEqual(3, self.registry.get_sample_value('g', {'a': '1', 'b': '2'}))

    def test_conflicting_configuration_rejected(self):
        # Processes sharing a directory and a full metric name must agree on
        # the label names and the limit.
        g1 = self._gauge(max_labelsets=1)
        g1.labels('a')
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = self._gauge(max_labelsets=2)
        with self.assertRaises(ValueError):
            g2.labels('a')
        g3 = self._gauge(labelnames=('other',), max_labelsets=1)
        with self.assertRaises(ValueError):
            g3.labels('a')

    def test_fork_does_not_register_until_first_mutation(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)
        g = self._gauge()
        child = g.labels('a')
        child.inc(5)
        pid = 1  # fork()
        # The fork alone produced no samples for the child process.
        self.assertEqual(5, self.registry.get_sample_value('g', {'l': 'a'}))
        self.assertEqual(
            [], [f for f in os.listdir(self.tempdir) if f.endswith('_1.db')])
        # The first mutation in the child registers the labelset for it.
        child.inc(1)
        self.assertEqual(6, self.registry.get_sample_value('g', {'l': 'a'}))
        # The child now holds the slot, so it survives the parent's exit.
        mark_process_dead(0, self.tempdir)
        self.assertEqual(1, self.registry.get_sample_value('g', {'l': 'a'}))
        pid = 2
        g2 = self._gauge()
        with self.assertRaises(ValueError):
            g2.labels('b')
        g2.labels('a').set(3)
        self.assertEqual(4, self.registry.get_sample_value('g', {'l': 'a'}))

    def test_child_registers_after_parent_cleanup(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)
        g = self._gauge()
        child = g.labels('a')
        child.inc(3)
        pid = 1  # fork()
        # The parent exits and is cleaned up before the child's first write.
        mark_process_dead(0, self.tempdir)
        child.set(2)
        self.assertEqual(2, self.registry.get_sample_value('g', {'l': 'a'}))

    def test_child_registration_can_be_rejected(self):
        pid = 0
        values.ValueClass = MultiProcessValue(lambda: pid)
        g = self._gauge()
        child = g.labels('a')
        child.inc(3)
        pid = 1  # fork()
        mark_process_dead(0, self.tempdir)  # the slot is freed
        pid = 2  # another process takes it with a different labelset
        other = self._gauge()
        other.labels('b').set(7)
        pid = 1  # back to the child, which has not registered yet
        with self.assertRaises(ValueError):
            child.inc(1)
        # The rejected call added no sample and changed no value.
        self.assertEqual(7, self.registry.get_sample_value('g', {'l': 'b'}))
        self.assertIsNone(self.registry.get_sample_value('g', {'l': 'a'}))

    def test_mark_process_dead_releases_only_unheld_slots(self):
        g1 = self._gauge()
        g1.labels('a').set(1)
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = self._gauge()
        g2.labels('a').set(2)
        mark_process_dead(123, self.tempdir)
        # 456 still uses the labelset, so its slot is not released.
        with self.assertRaises(ValueError):
            g2.labels('b')
        self.assertEqual(2, self.registry.get_sample_value('g', {'l': 'a'}))
        # Reporting the same exit again before pid reuse is harmless.
        mark_process_dead(123, self.tempdir)
        with self.assertRaises(ValueError):
            g2.labels('b')
        # Once the last holder is gone the slot is released.
        mark_process_dead(456, self.tempdir)
        values.ValueClass = MultiProcessValue(lambda: 789)
        g3 = self._gauge()
        g3.labels('b').set(4)
        self.assertEqual(4, self.registry.get_sample_value('g', {'l': 'b'}))
        self.assertIsNone(self.registry.get_sample_value('g', {'l': 'a'}))

    def test_restart_reuses_uncleaned_occupancy(self):
        g1 = self._gauge()
        g1.labels('a').set(7)
        # The process restarts with the same pid before any cleanup happened.
        values.ValueClass = MultiProcessValue(lambda: 123)
        g2 = self._gauge()
        g2.labels('a')
        with self.assertRaises(ValueError):
            g2.labels('b')
        # The value left behind by the previous incarnation is still there.
        self.assertEqual(7, self.registry.get_sample_value('g', {'l': 'a'}))

    def test_collect_lists_only_coexisting_labelsets(self):
        g1 = self._gauge()
        g1.labels('a').set(5)
        self.assertEqual(5, self.registry.get_sample_value('g', {'l': 'a'}))
        # 'a' is cleaned up before 'b' is registered: they never coexist.
        mark_process_dead(123, self.tempdir)
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = self._gauge()
        g2.labels('b').set(7)
        metrics = {m.name: m for m in self.collector.collect()}
        self.assertEqual([Sample('g', {'l': 'b'}, 7.0)], metrics['g'].samples)

    def test_collect_uses_point_in_time_snapshot(self):
        g1 = self._gauge(max_labelsets=2)
        g1.labels('a').set(5)
        # Snapshot taken before 'b' is registered.
        live = _live_livesum_labelsets(self.tempdir)
        values.ValueClass = MultiProcessValue(lambda: 456)
        g2 = self._gauge(max_labelsets=2)
        g2.labels('b').set(7)
        files = glob.glob(os.path.join(self.tempdir, '*.db'))
        metrics = {
            m.name: m for m in self.collector.merge(files, live_labelsets=live)
        }
        # 'b' was not registered when the snapshot was taken.
        self.assertEqual([Sample('g', {'l': 'a'}, 5.0)], metrics['g'].samples)
        # A fresh collection sees both, as they now coexist.
        metrics = {m.name: m for m in self.collector.collect()}
        self.assertEqual(
            [Sample('g', {'l': 'a'}, 5.0), Sample('g', {'l': 'b'}, 7.0)],
            sorted(metrics['g'].samples, key=lambda s: s.labels['l']))

    @unittest.skipUnless(hasattr(os, 'fork'), 'test requires os.fork')
    def test_processes_racing_for_last_slot_have_single_winner(self):
        values.ValueClass = MultiProcessValue()  # real pids
        children = 4
        pids = []
        for i in range(children):
            pid = os.fork()
            if pid == 0:  # child
                try:
                    g = Gauge('race', 'help', ['l'], registry=None,
                              multiprocess_mode='livesum', max_labelsets=1)
                    g.labels('c%d' % i)
                    os._exit(0)
                except ValueError:
                    os._exit(1)
            pids.append(pid)
        results = [os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) for pid in pids]
        # Only one of the new labelsets could be registered.
        self.assertEqual(1, results.count(0))
        self.assertEqual(children - 1, results.count(1))
        live = _live_livesum_labelsets(self.tempdir)
        self.assertEqual(1, len(live['race']))


class TestMmapedDict(unittest.TestCase):
    def setUp(self):
        fd, self.tempfile = tempfile.mkstemp()
        os.close(fd)
        self.d = mmap_dict.MmapedDict(self.tempfile)

    def test_process_restart(self):
        self.d.write_value('abc', 123.0)
        self.d.close()
        self.d = mmap_dict.MmapedDict(self.tempfile)
        self.assertEqual(123, self.d.read_value('abc'))
        self.assertEqual([('abc', 123.0)], list(self.d.read_all_values()))

    def test_expansion(self):
        key = 'a' * mmap_dict._INITIAL_MMAP_SIZE
        self.d.write_value(key, 123.0)
        self.assertEqual([(key, 123.0)], list(self.d.read_all_values()))

    def test_multi_expansion(self):
        key = 'a' * mmap_dict._INITIAL_MMAP_SIZE * 4
        self.d.write_value('abc', 42.0)
        self.d.write_value(key, 123.0)
        self.d.write_value('def', 17.0)
        self.assertEqual(
            [('abc', 42.0), (key, 123.0), ('def', 17.0)],
            list(self.d.read_all_values()))

    def test_corruption_detected(self):
        self.d.write_value('abc', 42.0)
        # corrupt the written data
        self.d._m[8:16] = b'somejunk'
        with self.assertRaises(RuntimeError):
            list(self.d.read_all_values())

    def tearDown(self):
        os.unlink(self.tempfile)


class TestUnsetEnv(unittest.TestCase):
    def setUp(self):
        self.registry = CollectorRegistry()
        fp, self.tmpfl = tempfile.mkstemp()
        os.close(fp)

    def test_unset_syncdir_env(self):
        self.assertRaises(
            ValueError, MultiProcessCollector, self.registry)

    def test_file_syncpath(self):
        registry = CollectorRegistry()
        self.assertRaises(
            ValueError, MultiProcessCollector, registry, self.tmpfl)

    def tearDown(self):
        os.remove(self.tmpfl)
