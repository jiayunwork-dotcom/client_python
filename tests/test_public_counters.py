import json
import os
import tempfile
import unittest

from prometheus_client import (
    CollectorRegistry, Counter, Gauge, generate_latest, make_wsgi_app,
)
from prometheus_client.core import CounterMetricFamily
from prometheus_client.openmetrics.exposition import (
    generate_latest as generate_latest_openmetrics,
)


class _Collector:
    def __init__(self, metrics):
        self._metrics = metrics

    def collect(self):
        return list(self._metrics)


class PublicCountersTest(unittest.TestCase):
    def setUp(self):
        self.registry = CollectorRegistry()
        self.directory = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.directory.name, 'state.json')

    def tearDown(self):
        self.directory.cleanup()

    def public(self, keep_labels, registry=None, path=None):
        registry = registry or self.registry
        path = path or self.path
        return registry.public_counters(path, keep_labels=keep_labels)

    def samples(self, public):
        result = {}
        for metric in public.collect():
            for sample in metric.samples:
                result[(sample.name, tuple(sorted(sample.labels.items())))] = sample.value
        return result

    def test_merges_by_retained_labels(self):
        c = Counter('requests', 'Requests handled', ['region', 'instance'],
                    registry=self.registry)
        c.labels('eu', 'a').inc(5)
        c.labels('eu', 'b').inc(2)
        c.labels('us', 'c').inc(7)

        public = self.public({'requests_total': ['region']}, registry=self.registry)
        self.assertEqual({
            ('requests_total', (('region', 'eu'),)): 7.0,
            ('requests_total', (('region', 'us'),)): 7.0,
        }, self.samples(public))

    def test_empty_keep_labels_publishes_unlabelled_sample(self):
        c = Counter('jobs', 'Jobs run', ['queue'], registry=self.registry)
        c.labels('a').inc(2)
        c.labels('b').inc(3)

        public = self.public({'jobs': []})
        self.assertEqual({('jobs_total', ()): 5.0}, self.samples(public))

    def test_published_samples_are_bare_totals(self):
        c = Counter('requests', 'Original help text', ['region', 'instance'],
                    registry=self.registry)
        c.labels('eu', 'a').inc(5)

        public = self.public({'requests_total': ['region']})
        metrics = list(public.collect())
        self.assertEqual(1, len(metrics))
        self.assertEqual('counter', metrics[0].type)
        self.assertEqual('', metrics[0].documentation)
        self.assertEqual(1, len(metrics[0].samples))
        sample = metrics[0].samples[0]
        self.assertEqual('requests_total', sample.name)
        self.assertEqual({'region': 'eu'}, sample.labels)
        self.assertIsNone(sample.timestamp)
        self.assertIsNone(sample.exemplar)
        self.assertNotIn('_created', generate_latest(public).decode())
        self.assertNotIn('Original help text', generate_latest(public).decode())

        openmetrics = generate_latest_openmetrics(public).decode()
        self.assertIn('requests_total{region="eu"} 5.0\n', openmetrics)
        self.assertNotIn('_created', openmetrics)
        self.assertNotIn('Exemplar', openmetrics)

    def test_unconfigured_families_are_not_published(self):
        Counter('wanted', 'wanted', registry=self.registry).inc(2)
        Counter('other', 'other', registry=self.registry).inc(3)
        Gauge('gauge', 'gauge', registry=self.registry).set(4)

        public = self.public({'wanted_total': []})
        self.assertEqual({('wanted_total', ()): 2.0}, self.samples(public))

    def test_original_registry_is_untouched(self):
        c = Counter('requests', 'Requests', ['region'], registry=self.registry)
        c.labels('eu').inc(2)
        before = generate_latest(self.registry)

        self.public({'requests_total': ['region']})

        self.assertEqual(before, generate_latest(self.registry))

    def test_increment_by_difference(self):
        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(3)
        public = self.public({'requests_total': []})
        self.assertEqual({('requests_total', ()): 3.0}, self.samples(public))

        c.labels('a').inc(4)
        self.assertEqual({('requests_total', ()): 7.0}, self.samples(public))

        # Equal reading adds nothing.
        self.assertEqual({('requests_total', ()): 7.0}, self.samples(public))

    def test_reset_adds_whole_new_value(self):
        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(10)
        public = self.public({'requests_total': []})
        self.assertEqual({('requests_total', ()): 10.0}, self.samples(public))

        # Simulate the source restarting from zero.
        c.labels('a')._value.set(0)
        c.labels('a').inc(3)
        self.assertEqual({('requests_total', ()): 13.0}, self.samples(public))

    def test_missing_source_keeps_state_and_resumes(self):
        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(10)
        public = self.public({'requests_total': []})
        self.assertEqual({('requests_total', ()): 10.0}, self.samples(public))

        # The source disappears from the original registry.
        self.registry.unregister(c)
        self.assertEqual({('requests_total', ()): 10.0}, self.samples(public))

        # It comes back and keeps being compared against its last reading.
        c2 = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c2.labels('a').inc(15)
        self.assertEqual({('requests_total', ()): 15.0}, self.samples(public))

    def test_state_survives_restart(self):
        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(10)
        self.assertEqual({('requests_total', ()): 10.0}, self.samples(self.public({'requests_total': []})))

        # A new process: new registry and new public registry, same state path.
        registry = CollectorRegistry()
        c = Counter('requests', 'Requests', ['instance'], registry=registry)
        c.labels('a').inc(2)
        public = self.public({'requests_total': []}, registry=registry)
        self.assertEqual({('requests_total', ()): 12.0}, self.samples(public))

        # The state file records the configuration.
        with open(self.path) as state_file:
            state = json.load(state_file)
        self.assertEqual(['requests_total'], sorted(state['config']))

    def test_sources_identified_by_full_labels(self):
        c = Counter('requests', 'Requests', ['region', 'instance'],
                    registry=self.registry)
        c.labels('eu', 'a').inc(1)
        c.labels('eu', 'b').inc(2)
        c.labels('us', 'a').inc(4)
        public = self.public({'requests_total': ['region']})
        self.assertEqual({
            ('requests_total', (('region', 'eu'),)): 3.0,
            ('requests_total', (('region', 'us'),)): 4.0,
        }, self.samples(public))

    def test_configuration_change_raises(self):
        public = self.public({'requests_total': ['region']})
        self.samples(public)
        with self.assertRaises(ValueError):
            self.public({'requests_total': ['instance']})
        with self.assertRaises(ValueError):
            self.public({})

    def test_configuration_change_after_restart_raises(self):
        self.samples(self.public({'requests_total': ['region']}))
        registry = CollectorRegistry()
        with self.assertRaises(ValueError):
            registry.public_counters(self.path,
                                     keep_labels={'requests_total': ['other']})

    def test_name_with_or_without_total(self):
        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(1)
        self.assertEqual(
            {('requests_total', ()): 1.0},
            self.samples(self.public({'requests_total': []})))
        tie = Counter('connections', 'Connections', ['instance'], registry=self.registry)
        tie.labels('a').inc(2)
        # Public family may also be named without the _total suffix.
        self.assertEqual(
            {('connections_total', ()): 2.0},
            self.samples(self.public(
                {'connections': []}, path=self.path + '.other')))

    def test_empty_observations_publish_nothing(self):
        public = self.public({'requests_total': []})
        self.assertEqual([], list(public.collect()))

    def test_original_registry_collected_once(self):
        class CountingCollector:
            def __init__(self, metric):
                self.metric = metric
                self.calls = 0

            def collect(self):
                self.calls += 1
                return [self.metric]

        family = CounterMetricFamily('requests', 'Requests', labels=['instance'])
        family.add_metric(['a'], 4)
        collector = CountingCollector(family)
        self.registry.register(collector)

        public = self.public({'requests_total': []})
        self.samples(public)
        self.assertEqual(1, collector.calls)

    def test_shared_paths_are_serial(self):
        first = CollectorRegistry()
        second = CollectorRegistry()
        c1 = Counter('requests', 'Requests', ['instance'], registry=first)
        c2 = Counter('requests', 'Requests', ['instance'], registry=second)
        c1.labels('a').inc(3)
        c2.labels('b').inc(5)

        public1 = self.public({'requests_total': []}, registry=first)
        public2 = self.public({'requests_total': []}, registry=second)
        self.assertEqual({('requests_total', ()): 3.0}, self.samples(public1))
        self.assertEqual({('requests_total', ()): 8.0}, self.samples(public2))

    def test_shared_path_concurrent_scrapes(self):
        import threading

        registries = [CollectorRegistry() for _ in range(4)]
        for index, registry in enumerate(registries):
            Counter('requests', 'Requests', ['instance'],
                    registry=registry).labels(str(index)).inc(1)
        publics = [
            self.public({'requests_total': []}, registry=registry)
            for registry in registries
        ]

        errors = []
        totals = []
        lock = threading.Lock()

        def scrape(public):
            try:
                with lock:
                    totals.append(sum(self.samples(public).values()))
            except Exception as error:  # pragma: no cover
                errors.append(error)

        threads = [threading.Thread(target=scrape, args=(p,)) for p in publics]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual([], errors)
        self.assertEqual([1.0, 2.0, 3.0, 4.0], sorted(totals))
        self.assertEqual({('requests_total', ()): 4.0}, self.samples(publics[0]))

    def test_interrupted_commit_keeps_previous_state(self):
        from unittest.mock import patch

        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(2)
        public = self.public({'requests_total': []})
        self.assertEqual({('requests_total', ()): 2.0}, self.samples(public))
        with open(self.path) as state_file:
            before = state_file.read()

        c.labels('a').inc(3)
        with patch('prometheus_client.public_counters.os.replace',
                   side_effect=OSError('interrupted')):
            with self.assertRaises(ValueError):
                list(public.collect())

        with open(self.path) as state_file:
            self.assertEqual(before, state_file.read())
        # The next scrape resumes from the uncommitted reading.
        self.assertEqual({('requests_total', ()): 5.0}, self.samples(public))

    def test_asgi_returns_503_on_failure(self):
        import asyncio

        Gauge('requests', 'Requests', registry=self.registry).set(1)
        public = self.public({'requests_total': []})
        from prometheus_client import make_asgi_app

        scope = {'type': 'http', 'headers': [], 'query_string': b'', 'path': '/'}
        sent = []

        async def receive():
            return {'type': 'http.request', 'body': b''}

        async def send(message):
            sent.append(message)

        asyncio.run(make_asgi_app(public)(scope, receive, send))

        self.assertEqual('http.response.start', sent[0]['type'])
        self.assertEqual(503, sent[0]['status'])
        self.assertEqual(b'public counters unavailable', sent[1]['body'])

    def test_failure_does_not_commit_partial_batch(self):
        c = Counter('requests', 'Requests', ['instance'], registry=self.registry)
        c.labels('a').inc(2)
        Counter('jobs', 'Jobs', ['instance'], registry=self.registry).labels('a').inc(1)
        public = self.public({'requests_total': [], 'jobs_total': []})
        self.assertEqual({('requests_total', ()): 2.0,
                          ('jobs_total', ()): 1.0}, self.samples(public))
        with open(self.path) as state_file:
            before = state_file.read()

        # A configured family turns into a Gauge: the batch must not be applied.
        broken = CollectorRegistry()
        Counter('jobs', 'Jobs', ['instance'], registry=broken).labels('b').inc(1)
        Gauge('requests', 'Requests', ['instance'], registry=broken).labels('b').set(1)
        broken_public = broken.public_counters(
            self.path, keep_labels={'requests_total': [], 'jobs_total': []})
        with self.assertRaises(ValueError):
            list(broken_public.collect())

        with open(self.path) as state_file:
            self.assertEqual(before, state_file.read())

    def test_duplicate_source_in_batch_fails(self):
        family = CounterMetricFamily('requests', 'Requests', labels=['instance'])
        family.add_metric(['a'], 1)
        family.samples.append(family.samples[0]._replace(value=2))
        self.registry.register(_Collector([family]))
        public = self.public({'requests_total': []})
        with self.assertRaises(ValueError):
            list(public.collect())

    def test_missing_retained_label_fails(self):
        Counter('requests', 'Requests', ['instance'], registry=self.registry).labels('a').inc()
        public = self.public({'requests_total': ['missing']})
        with self.assertRaises(ValueError):
            list(public.collect())

    def test_negative_reading_fails(self):
        family = CounterMetricFamily('requests', 'Requests')
        family.add_metric([], -1)
        self.registry.register(_Collector([family]))
        public = self.public({'requests_total': []})
        with self.assertRaises(ValueError):
            list(public.collect())

    def test_non_finite_reading_fails(self):
        for value in (float('nan'), float('inf')):
            registry = CollectorRegistry()
            family = CounterMetricFamily('requests', 'Requests')
            family.add_metric([], value)
            registry.register(_Collector([family]))
            public = registry.public_counters(
                self.path + str(value), keep_labels={'requests_total': []})
            with self.assertRaises(ValueError):
                list(public.collect())

    def test_config_family_not_counter_fails(self):
        Gauge('requests', 'Requests', registry=self.registry).set(1)
        public = self.public({'requests_total': []})
        with self.assertRaises(ValueError):
            list(public.collect())

    def test_wsgi_returns_503_on_failure(self):
        from wsgiref.util import setup_testing_defaults
        Gauge('requests', 'Requests', registry=self.registry).set(1)
        public = self.public({'requests_total': []})
        app = make_wsgi_app(public)
        environ = {}
        setup_testing_defaults(environ)
        captured = {}

        def start_response(status, headers, exc_info=None):
            captured['status'] = status
            captured['headers'] = headers

        body = app(environ, start_response)
        self.assertEqual('503 Service Unavailable', captured['status'])
        self.assertEqual([b'public counters unavailable'], body)

    def test_wsgi_name_filter(self):
        Counter('requests', 'Requests', registry=self.registry).inc(2)
        Counter('jobs', 'Jobs', registry=self.registry).inc(3)
        public = self.public({'requests_total': [], 'jobs_total': []})
        app = make_wsgi_app(public)
        environ = {'QUERY_STRING': 'name[]=jobs_total'}
        from wsgiref.util import setup_testing_defaults
        setup_testing_defaults(environ)
        output = b''.join(app(environ, lambda status, headers, exc_info=None: None))
        self.assertIn(b'jobs_total 3.0', output)
        self.assertNotIn(b'requests_total', output)

    def test_rejects_invalid_configuration(self):
        with self.assertRaises(ValueError):
            self.public({'requests_total': 'region'})
        with self.assertRaises(ValueError):
            self.public({'requests_total': ['bad-label']})
        with self.assertRaises(ValueError):
            self.public({'requests_total': ['region', 'region']})


if __name__ == '__main__':
    unittest.main()
