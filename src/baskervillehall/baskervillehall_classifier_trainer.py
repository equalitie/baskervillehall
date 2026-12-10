"""
Classifier trainer for baskerville_score_4 (global XGBoost model).

Unlike baskervillehall_trainer.py which trains per-domain Isolation Forest models,
this trainer:
  - Collects sessions from ALL domains combined (global model)
  - Labels by what happened at the edge: bot = a browser-UA session whose IP failed a banjax
    challenge, human = a session that solved one (see _label_by_outcome)
  - Trains a single XGBoost BaskervilleClassifier
  - Saves to {s3_path}_classifier/global/generic/
  - Retrains on a fixed TTL (default 4 hours)
"""

import gc
import json
import logging
import math
import time
import time as time_module
import random
from collections import Counter

import numpy as np
from kafka import KafkaConsumer

from baskervillehall.baskerville_classifier import BaskervilleClassifier
from baskervillehall.baskervillehall_isolation_forest import ModelType
from baskervillehall.model_io import ModelIO

# Session fields needed for feature extraction and labeling
_SESSION_KEYS = {
    'requests', 'duration', 'start', 'timezone',
    'ciphers', 'num_languages', 'ua_score', 'fingerprints_score',
    'primary_session', 'bad_bot', 'human', 'passed_challenge',
    'valid_browser_ciphers', 'weak_cipher', 'headless_ua', 'bot_ua',
    'ai_bot_ua', 'verified_bot', 'short_ua', 'asset_only',
    'country', 'cipher', 'cipher_type', 'datacenter_asn',
    'request_rate',
}

_REQUEST_KEYS = {'ts', 'code', 'url', 'payload', 'edge', 'ua', 'query', 'type', 'method', 'static'}


def _strip_session(session):
    """Strip session to only the fields needed for training, reducing memory."""
    stripped = {k: session[k] for k in _SESSION_KEYS if k in session}
    if 'requests' in stripped:
        stripped['requests'] = [
            {k: r[k] for k in _REQUEST_KEYS if k in r}
            for r in stripped['requests']
        ]
    return stripped


def _entropy(requests):
    """Shannon entropy of full URL distribution (url + query string)."""
    if not requests:
        return 0.0
    urls = []
    for r in requests:
        url = r.get('url', '')
        query = r.get('query', '')
        full = url + ('?' + query if query else '')
        urls.append(full)
    counter = Counter(urls)
    total = len(urls)
    ent = 0.0
    for count in counter.values():
        p = count / total
        if p > 0:
            ent -= p * math.log2(p)
    return ent


# At most this many sessions per IP, so a few busy addresses do not make the dataset.
MAX_SESSIONS_PER_IP = 5
# Humans per bot at most (bots with a failed challenge are rare).
MAX_HUMANS_PER_BOT = 8
# Fewer labelled bots than this: keep the current model.
MIN_BOTS = 200
# An IP that got the challenge page this many times in the window and never passed it counts as
# failed: banjax bans mostly drop requests before nginx, so explicit failures are rare in the logs
# (5-22 IPs per hour against ~90 in Kibana), while scripts that cannot solve the challenge just
# keep getting the page. People pass it the first time.
MIN_CHALLENGES_WITHOUT_PASS = 3


def _is_declared_bot(session):
    """The UA says it is a bot. These sessions are not the classifier's job (it scores sessions
    that look human) and used to be its bot label, which leaked the UA into the model."""
    return bool(session.get('headless_ua') or session.get('ai_bot_ua') or session.get('bot_ua'))


def _label_by_outcome(ip, passed_challenge, failed_ips):
    """1 (bot): the IP failed a banjax challenge in the collected window, in any session (bots
    often fail in short cookieless sessions). 0 (human): the session solved a challenge.
    None: no outcome, left out. Labels come from the edge, not from the session's own features,
    so the model cannot learn the labelling rule. December 2026 experiment, held-out IPs: AUC
    0.98 with these labels, 0.80 for the old UA-based labels."""
    if ip in failed_ips:
        return 1
    if passed_challenge:
        return 0
    return None


class BaskervillehallClassifierTrainer:
    """
    Production trainer for the global XGBoost classifier (baskerville_score_4).
    Runs as a separate Kubernetes pod alongside baskervillehall_trainer.
    """

    HOST = 'global'  # model is global, not per-domain

    def __init__(
            self,
            topic_sessions='BASKERVILLEHALL_SESSIONS',
            group_id='classifier_train_pipeline',
            kafka_connection=None,
            s3_connection=None,
            s3_path='/',
            num_sessions=50000,
            min_dataset_size=1000,
            dataset_delay_from_now_in_minutes=2,
            model_ttl_in_minutes=240,
            wait_time_minutes=5,
            n_estimators=1000,
            kafka_timeout_ms=1000,
            kafka_max_size=200,
            validate_sample_size=5000,
            logger=None,
    ):
        if kafka_connection is None:
            kafka_connection = {'bootstrap_servers': 'localhost:9092'}
        if s3_connection is None:
            s3_connection = {}

        self.topic_sessions = topic_sessions
        self.group_id = group_id
        self.kafka_connection = kafka_connection
        self.s3_connection = s3_connection
        # Classifier models are stored under a separate S3 prefix
        self.s3_path = f'{s3_path}_classifier'
        self.num_sessions = num_sessions
        self.min_dataset_size = min_dataset_size
        self.dataset_delay_from_now_in_minutes = dataset_delay_from_now_in_minutes
        self.model_ttl_in_minutes = model_ttl_in_minutes
        self.wait_time_minutes = wait_time_minutes
        self.n_estimators = n_estimators
        self.kafka_timeout_ms = kafka_timeout_ms
        self.kafka_max_size = kafka_max_size
        self.validate_sample_size = validate_sample_size
        self.logger = logger if logger else logging.getLogger(self.__class__.__name__)

        self._last_trained_at = None

    def _is_ttl_expired(self):
        if self._last_trained_at is None:
            return True
        elapsed_minutes = (time.time() - self._last_trained_at) / 60
        return elapsed_minutes >= self.model_ttl_in_minutes

    def _collect_sessions(self, consumer):
        """
        Seek the Kafka topic to the beginning and collect candidate sessions (the population the
        classifier scores: browser UA, enough requests, with a cookie) together with the set of IPs
        that failed a challenge anywhere in the window. Labels are assigned at the end
        (_label_by_outcome), because an IP often fails a challenge after its other sessions.
        Returns labelled sessions, labels and a sample of unlabelled sessions for validation.
        """
        candidates = []          # (ip, stripped session, passed_challenge)
        failed_ips = set()
        challenged_per_ip = Counter()
        passed_ips = set()
        per_ip = Counter()
        time_now = int(time.time())
        skipped_filter = skipped_declared = 0
        max_candidates = self.num_sessions * 4

        # Each partition is read up to the current-time boundary on its own: stopping everything at
        # the first recent message left the other partitions unread (a 32 h topic gave ~1 h of data).
        consumer.resume(*consumer.assignment())
        consumer.seek_to_beginning()
        done_partitions = set()
        self.logger.info(f'Collecting up to {max_candidates} candidate sessions...')

        exhausted = False
        empty_polls = 0
        while not exhausted and len(candidates) < max_candidates:
            raw_messages = consumer.poll(
                timeout_ms=self.kafka_timeout_ms,
                max_records=self.kafka_max_size,
            )
            if not raw_messages:
                empty_polls += 1    # a slow fetch also returns nothing: give it a few tries
                if empty_polls >= 10:
                    self.logger.info('No more messages from Kafka — topic exhausted.')
                    break
                continue
            empty_polls = 0

            for tp, messages in raw_messages.items():
                if tp in done_partitions:
                    continue
                for message in messages:
                    age_minutes = (time_now - message.timestamp / 1000) / 60
                    if age_minutes < self.dataset_delay_from_now_in_minutes:
                        done_partitions.add(tp)
                        consumer.pause(tp)
                        break
                    if not message.value:
                        continue

                    session = json.loads(message.value.decode('utf-8'))
                    ip = session.get('ip', '')
                    if session.get('failed_challenge'):
                        failed_ips.add(ip)
                    challenged_per_ip[ip] += int(session.get('challenged_count', 0) or 0)
                    if session.get('passed_challenge'):
                        passed_ips.add(ip)

                    if (session.get('asset_only', False) or session.get('primary_session', False)
                            or session.get('verified_bot', False) or len(session.get('requests', [])) < 8):
                        skipped_filter += 1
                        continue
                    if _is_declared_bot(session):
                        skipped_declared += 1
                        continue
                    if per_ip[ip] >= MAX_SESSIONS_PER_IP or len(candidates) >= max_candidates:
                        continue
                    per_ip[ip] += 1
                    candidates.append((ip, _strip_session(session), bool(session.get('passed_challenge'))))

            if done_partitions >= consumer.assignment():
                self.logger.info('All partitions reached the current-time boundary.')
                exhausted = True

        never_passed = {ip for ip, n in challenged_per_ip.items()
                        if n >= MIN_CHALLENGES_WITHOUT_PASS and ip not in passed_ips}
        self.logger.info(f'Bot IPs: {len(failed_ips)} with a failed challenge, '
                         f'{len(never_passed - failed_ips)} more challenged {MIN_CHALLENGES_WITHOUT_PASS}+ times without passing.')
        failed_ips |= never_passed

        bots, humans, unlabeled_sample = [], [], []
        for ip, s, passed in candidates:
            label = _label_by_outcome(ip, passed, failed_ips)
            if label == 1:
                bots.append(s)
            elif label == 0:
                humans.append(s)
            elif len(unlabeled_sample) < self.validate_sample_size:
                unlabeled_sample.append(s)
        if len(humans) > MAX_HUMANS_PER_BOT * len(bots):
            humans = random.Random(0).sample(humans, MAX_HUMANS_PER_BOT * len(bots))

        self.logger.info(
            f'Collection done: {len(candidates)} candidates, {len(failed_ips)} IPs failed a challenge; '
            f'labelled bots={len(bots)}, humans={len(humans)}, {len(unlabeled_sample)} unlabelled for validation. '
            f'Skipped: filter={skipped_filter}, declared bots={skipped_declared}.'
        )
        if len(bots) < MIN_BOTS:
            self.logger.warning(f'Only {len(bots)} labelled bots (< {MIN_BOTS}): keeping the current model.')
            return [], [], unlabeled_sample
        sessions = bots + humans
        labels = [1] * len(bots) + [0] * len(humans)
        return sessions, labels, unlabeled_sample

    def _validate_on_unlabeled(self, model, unlabeled_sample):
        """
        Score a sample of unlabeled (uncertain) sessions with the trained model and
        log the score distribution. This tells us how the model behaves in the grey zone
        — sessions that neither clearly flagged as bots nor confirmed as humans.
        """
        if not unlabeled_sample:
            return

        try:
            scores = model.predict_proba(unlabeled_sample)
            scores = np.array(scores)

            buckets = [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.01]
            counts = np.histogram(scores, bins=buckets)[0]
            pct = counts / len(scores) * 100

            self.logger.info(
                f'Score distribution on {len(scores)} unlabeled (uncertain) sessions:'
            )
            labels_str = ['0.0-0.1', '0.1-0.2', '0.2-0.3', '0.3-0.4', '0.4-0.5',
                          '0.5-0.6', '0.6-0.7', '0.7-0.8', '0.8-0.9', '0.9-1.0']
            for label, p in zip(labels_str, pct):
                bar = '#' * int(p / 2)
                self.logger.info(f'  {label}: {p:5.1f}% {bar}')

            threshold = model.threshold
            above = (scores >= threshold).sum()
            self.logger.info(
                f'  => {above} / {len(scores)} ({above/len(scores)*100:.1f}%) '
                f'would be challenged (score >= threshold={threshold:.3f})'
            )
            p10, p25, p50, p75, p90 = np.percentile(scores, [10, 25, 50, 75, 90])
            self.logger.info(
                f'  Percentiles: p10={p10:.3f} p25={p25:.3f} p50={p50:.3f} '
                f'p75={p75:.3f} p90={p90:.3f}'
            )
        except Exception:
            self.logger.exception('Validation on unlabeled sessions failed (non-fatal).')

    def _train_and_save(self, sessions, labels, unlabeled_sample=None):
        """Train XGBoost classifier on labeled sessions and save to S3."""
        if len(sessions) < self.min_dataset_size:
            self.logger.warning(
                f'Too few labeled sessions: {len(sessions)} < {self.min_dataset_size}. Skipping training.'
            )
            return False

        n_bots = sum(labels)
        n_humans = len(labels) - n_bots
        self.logger.info(
            f'Training classifier on {len(sessions)} sessions '
            f'(bots={n_bots} / {n_bots/len(labels)*100:.1f}%, '
            f'humans={n_humans} / {n_humans/len(labels)*100:.1f}%)'
        )

        model = BaskervilleClassifier(
            n_estimators=self.n_estimators,
            logger=self.logger,
        )

        model.fit(sessions, np.array(labels))

        self.logger.info(
            f'Classifier trained: AUC-PR={model.aucpr_test:.4f}, '
            f'threshold={model.threshold:.3f}, F1={model.best_f1:.3f}, '
            f'best_round={model.best_round}'
        )

        if unlabeled_sample:
            self._validate_on_unlabeled(model, unlabeled_sample)

        model.clear_embeddings()
        model_io = ModelIO(**self.s3_connection, logger=self.logger)
        model_io.save(model, self.s3_path, self.HOST, model_type=ModelType.GENERIC)
        self.logger.info(f'Classifier model saved to {self.s3_path}/{self.HOST}/generic')

        del model
        gc.collect()
        return True

    def run(self):
        consumer_opts = dict(self.kafka_connection)
        consumer_opts.update({
            'fetch_max_bytes': 16 * 1024 * 1024,
            'max_partition_fetch_bytes': 4 * 1024 * 1024,
            'fetch_min_bytes': 1024 * 1024,
            'fetch_max_wait_ms': 500,
            'receive_buffer_bytes': 4 * 1024 * 1024,
            'send_buffer_bytes': 1024 * 1024,
            'enable_auto_commit': True,
            'request_timeout_ms': 60000,
            'session_timeout_ms': 20000,
            'group_id': self.group_id,
            'auto_offset_reset': 'earliest',
        })

        consumer = KafkaConsumer(**consumer_opts)
        consumer.subscribe([self.topic_sessions])

        # Wait up to 30s for partition assignment
        start = time_module.time()
        while not consumer.assignment():
            consumer.poll(timeout_ms=1000)
            if time_module.time() - start > 30:
                break
        self.logger.info(f'Assigned partitions: {consumer.assignment()}')
        self.logger.info(
            f'Classifier trainer started. topic={self.topic_sessions}, '
            f'ttl={self.model_ttl_in_minutes}min, target_sessions={self.num_sessions}'
        )

        while True:
            try:
                if not self._is_ttl_expired():
                    remaining = self.model_ttl_in_minutes - (time.time() - self._last_trained_at) / 60
                    self.logger.info(
                        f'Model TTL not expired. Next training in {remaining:.1f} min. '
                        f'Sleeping {self.wait_time_minutes} min...'
                    )
                    time.sleep(self.wait_time_minutes * 60)
                    continue

                self.logger.info('TTL expired — starting classifier training cycle.')
                sessions, labels, unlabeled_sample = self._collect_sessions(consumer)

                success = self._train_and_save(sessions, labels, unlabeled_sample)
                del sessions, labels, unlabeled_sample
                gc.collect()

                if success:
                    self._last_trained_at = time.time()
                    self.logger.info(
                        f'Training successful. Next training in {self.model_ttl_in_minutes} min.'
                    )
                else:
                    self.logger.warning(
                        f'Training skipped. Retrying in {self.wait_time_minutes} min.'
                    )
                    time.sleep(self.wait_time_minutes * 60)

            except Exception:
                self.logger.exception('Exception in classifier trainer loop. Retrying...')
                time.sleep(self.wait_time_minutes * 60)
