# Copyright (C) 2015 Cisco Systems, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

from unittest import mock

from oslo_serialization import jsonutils
import testscenarios

import oslo_messaging
from oslo_messaging.tests import utils as test_utils

try:
    from confluent_kafka import KafkaException
    from oslo_messaging._drivers import impl_kafka as kafka_driver
except ImportError:
    KafkaException = kafka_driver = None

load_tests = testscenarios.load_tests_apply_scenarios


class TestKafkaDriverLoad(test_utils.BaseTestCase):
    def setUp(self):
        super().setUp()
        self._require_library('confluent_kafka')
        self.messaging_conf.transport_url = 'kafka:/'

    def test_driver_load(self):
        transport = oslo_messaging.get_notification_transport(self.conf)
        self.assertIsInstance(transport._driver, kafka_driver.KafkaDriver)


class TestKafkaTransportURL(test_utils.BaseTestCase):
    scenarios = [
        (
            'port',
            dict(
                url='kafka://localhost:1234',
                expected=dict(
                    hostaddrs=['localhost:1234'],
                    username=None,
                    password=None,
                    vhost=None,
                ),
            ),
        ),
        (
            'vhost',
            dict(
                url='kafka://localhost:1234/my_host',
                expected=dict(
                    hostaddrs=['localhost:1234'],
                    username=None,
                    password=None,
                    vhost='my_host',
                ),
            ),
        ),
        (
            'two',
            dict(
                url='kafka://localhost:1234,localhost2:1234',
                expected=dict(
                    hostaddrs=['localhost:1234', 'localhost2:1234'],
                    username=None,
                    password=None,
                    vhost=None,
                ),
            ),
        ),
        (
            'user',
            dict(
                url='kafka://stack:stacksecret@localhost:9092/my_host',
                expected=dict(
                    hostaddrs=['localhost:9092'],
                    username='stack',
                    password='stacksecret',
                    vhost='my_host',
                ),
            ),
        ),
        (
            'user2',
            dict(
                url='kafka://stack:stacksecret@localhost:9092,'
                'stack2:stacksecret2@localhost:1234/my_host',
                expected=dict(
                    hostaddrs=['localhost:9092', 'localhost:1234'],
                    username='stack',
                    password='stacksecret',
                    vhost='my_host',
                ),
            ),
        ),
        (
            'ipv4',
            dict(
                url='kafka://127.0.0.1:1234',
                expected=dict(
                    hostaddrs=['127.0.0.1:1234'],
                    username=None,
                    password=None,
                    vhost=None,
                ),
            ),
        ),
        (
            'ipv6',
            dict(
                url='kafka://[::1]:1234',
                expected=dict(
                    hostaddrs=['[::1]:1234'],
                    username=None,
                    password=None,
                    vhost=None,
                ),
            ),
        ),
    ]

    def setUp(self):
        super().setUp()
        self._require_library('confluent_kafka')
        self.messaging_conf.transport_url = 'kafka:/'

    def test_transport_url(self):
        transport = oslo_messaging.get_notification_transport(
            self.conf, self.url
        )
        self.addCleanup(transport.cleanup)
        driver = transport._driver

        self.assertIsInstance(driver, kafka_driver.KafkaDriver)
        self.assertEqual(self.expected['hostaddrs'], driver.pconn.hostaddrs)
        self.assertEqual(self.expected['username'], driver.pconn.username)
        self.assertEqual(self.expected['password'], driver.pconn.password)
        self.assertEqual(self.expected['vhost'], driver.virtual_host)


class TestKafkaDriver(test_utils.BaseTestCase):
    """Unit Test cases to test the kafka driver"""

    def setUp(self):
        super().setUp()
        self._require_library('confluent_kafka')
        self.messaging_conf.transport_url = 'kafka:/'
        transport = oslo_messaging.get_notification_transport(self.conf)
        self.driver = transport._driver

    def test_send(self):
        target = oslo_messaging.Target(topic="topic_test")
        self.assertRaises(
            NotImplementedError, self.driver.send, target, {}, {}
        )

    def test_send_notification(self):
        target = oslo_messaging.Target(topic="topic_test")

        with mock.patch("confluent_kafka.Producer") as producer:
            self.driver.send_notification(
                target, {}, {"payload": ["test_1"]}, None, retry=3
            )
            producer.assert_called_once_with(
                {
                    'bootstrap.servers': '',
                    'linger.ms': mock.ANY,
                    'batch.num.messages': mock.ANY,
                    'compression.codec': 'none',
                    'security.protocol': 'PLAINTEXT',
                    'sasl.mechanism': 'PLAIN',
                    'sasl.username': mock.ANY,
                    'sasl.password': mock.ANY,
                    'ssl.ca.location': '',
                    'ssl.certificate.location': '',
                    'ssl.key.location': '',
                    'ssl.key.password': '',
                }
            )

    def test_send_notification_retries_on_buffer_error(self):
        target = oslo_messaging.Target(topic="topic_test")

        with mock.patch("confluent_kafka.Producer") as producer:
            fake_producer = mock.MagicMock()
            fake_producer.produce = mock.Mock(
                side_effect=[BufferError, BufferError, None]
            )
            producer.return_value = fake_producer

            self.driver.send_notification(
                target, {}, {"payload": ["test_1"]}, None, retry=3
            )

            assert fake_producer.produce.call_count == 3

    def test_send_notification_stops_on_kafka_error(self):
        target = oslo_messaging.Target(topic="topic_test")

        with mock.patch("confluent_kafka.Producer") as producer:
            fake_producer = mock.MagicMock()
            fake_producer.produce = mock.Mock(
                side_effect=[KafkaException, None]
            )
            producer.return_value = fake_producer

            self.driver.send_notification(
                target, {}, {"payload": ["test_1"]}, None, retry=3
            )

            assert fake_producer.produce.call_count == 1

    def test_listen(self):
        target = oslo_messaging.Target(topic="topic_test")
        self.assertRaises(
            NotImplementedError, self.driver.listen, target, None, None
        )

    def test_listen_for_notifications(self):
        targets_and_priorities = [
            (oslo_messaging.Target(topic="topic_test_1"), "sample"),
        ]
        with mock.patch("confluent_kafka.Consumer") as consumer:
            self.driver.listen_for_notifications(
                targets_and_priorities, "kafka_test", 1000, 10
            )
            consumer.assert_called_once_with(
                {
                    'bootstrap.servers': '',
                    'enable.partition.eof': False,
                    'group.id': 'kafka_test',
                    'enable.auto.commit': mock.ANY,
                    'max.partition.fetch.bytes': mock.ANY,
                    'security.protocol': 'PLAINTEXT',
                    'sasl.mechanism': 'PLAIN',
                    'sasl.username': mock.ANY,
                    'sasl.password': mock.ANY,
                    'ssl.ca.location': '',
                    'ssl.certificate.location': '',
                    'ssl.key.location': '',
                    'ssl.key.password': '',
                    'default.topic.config': {'auto.offset.reset': 'earliest'},
                }
            )

    def test_cleanup(self):
        listeners = [mock.MagicMock(), mock.MagicMock()]
        self.driver.listeners.extend(listeners)
        self.driver.cleanup()
        for listener in listeners:
            listener.close.assert_called_once_with()


class TestKafkaConnection(test_utils.BaseTestCase):
    def setUp(self):
        super().setUp()
        self._require_library('confluent_kafka')
        self.messaging_conf.transport_url = 'kafka:/'
        transport = oslo_messaging.get_notification_transport(self.conf)
        self.driver = transport._driver

    def test_notify(self):

        with mock.patch("confluent_kafka.Producer") as producer:
            self.driver.pconn.notify_send(
                "fake_topic",
                {"fake_ctxt": "fake_param"},
                {"fake_text": "fake_message_1"},
                10,
            )
            assert producer.call_count == 1


class TestKafkaListener(test_utils.BaseTestCase):
    def setUp(self):
        super().setUp()
        self._require_library('confluent_kafka')

    def test_delivers_message_available_before_listener_starts(self):
        message = kafka_driver.pack_message({'user': 'test'}, {'value': 42})
        conn = mock.Mock()
        conn.consume.side_effect = [
            [jsonutils.dumps(message)],
            kafka_driver.driver_common.Timeout(),
        ]

        listener = kafka_driver.KafkaListener(conn)
        incoming = listener.poll(timeout=0)

        self.assertEqual(1, len(incoming))
        self.assertEqual({'user': 'test'}, incoming[0].ctxt)
        self.assertEqual({'value': 42}, incoming[0].message)

    @staticmethod
    def _messages(*values):
        return [
            jsonutils.dumps(kafka_driver.pack_message({}, {'value': value}))
            for value in values
        ]

    def test_delivers_fetched_messages_after_stop(self):
        conn = mock.Mock()
        conn.consume.return_value = self._messages(1, 2, 3)
        listener = kafka_driver.KafkaListener(conn)
        first = listener.poll(timeout=0, batch_size=1)

        listener.stop()
        rest = []
        while incoming := listener.poll(timeout=0, batch_size=1):
            rest.extend(incoming)

        self.assertEqual({'value': 1}, first[0].message)
        self.assertEqual(
            [{'value': 2}, {'value': 3}], [m.message for m in rest]
        )
        conn.consume.assert_called_once()

    def test_delivers_messages_fetched_while_stopping(self):
        conn = mock.Mock()
        listener = kafka_driver.KafkaListener(conn)

        def consume(timeout):
            listener.stop()
            return self._messages(1)

        conn.consume.side_effect = consume

        incoming = listener.poll(timeout=0, batch_size=1)

        self.assertEqual([{'value': 1}], [m.message for m in incoming])
        self.assertIsNone(listener.poll(timeout=0, batch_size=1) or None)


class TestKafkaConsumerCommit(test_utils.BaseTestCase):
    """What a failed offset commit does to the messages already fetched."""

    def setUp(self):
        super().setUp()
        self._require_library('confluent_kafka')
        self.messaging_conf.transport_url = 'kafka://localhost:9092//'
        transport = oslo_messaging.get_notification_transport(self.conf)
        self.conn = kafka_driver.ConsumerConnection(
            self.conf, transport._driver._url
        )
        self.conn.consumer = mock.Mock()
        self.conn.on_assign(
            self.conn.consumer,
            [kafka_driver.confluent_kafka.TopicPartition('topic', 0)],
        )

    @staticmethod
    def _message(value):
        message = mock.Mock()
        message.topic.return_value = 'topic'
        message.partition.return_value = 0
        message.value.return_value = value
        return message

    @staticmethod
    def _not_coordinator():
        return kafka_driver.KafkaException(
            kafka_driver.confluent_kafka.KafkaError(
                kafka_driver.confluent_kafka.KafkaError.NOT_COORDINATOR
            )
        )

    def test_messages_survive_a_failed_commit(self):
        # The consumer has moved past these messages and will not fetch them
        # again, so this is the only chance to deliver them.
        self.conn.consumer.consume.return_value = [
            self._message(b'one'),
            self._message(b'two'),
        ]
        self.conn.consumer.commit.side_effect = self._not_coordinator()

        self.assertEqual([b'one', b'two'], self.conn.consume(timeout=1))

    def test_failed_commit_is_logged(self):
        self.conn.consumer.consume.return_value = [self._message(b'one')]
        self.conn.consumer.commit.side_effect = self._not_coordinator()

        with mock.patch.object(kafka_driver.LOG, 'warning') as warning:
            self.conn.consume(timeout=1)

        warning.assert_called_once()

    def test_next_poll_commits_again(self):
        self.conn.consumer.consume.side_effect = [
            [self._message(b'one')],
            [self._message(b'two')],
        ]
        self.conn.consumer.commit.side_effect = [self._not_coordinator(), None]

        self.assertEqual([b'one'], self.conn.consume(timeout=1))
        self.assertEqual([b'two'], self.conn.consume(timeout=1))
        self.assertEqual(2, self.conn.consumer.commit.call_count)
