"""Reproduce the observed broadcast wire outcomes without making relay calls.

The three checks model the pinned application decoders documented in
first-tranche.md. They do not execute the upstream apps or propose a
replacement encoding.
"""
import json
import unittest

EVENT_ID = 'a' * 64
SUB = 'publish_event_' + EVENT_ID


def event_frame(acknowledgment):
    results = [{'event_id': EVENT_ID, 'responses': [
        ['wss://local.nostrmash', acknowledgment],
        ['wss://example.invalid', ['OK', EVENT_ID, True, '']],
    ]}]
    return ['EVENT', SUB, {'kind': 10000149, 'content': json.dumps(results)}]


def for_local_outcome(frame):
    _, local = json.loads(frame[2]['content'])[0]['responses'][0]
    return local[2]


def ios_accepts(frame):
    _, status = json.loads(frame[2]['content'])[0]['responses'][0]
    return isinstance(status, str) and json.loads(status)[0] == 'OK'


def android_decodes(frame):
    return (frame[2]['kind'] == 10000149 and
            all(isinstance(value, str) for row in json.loads(frame[2]['content'])
                for response in row['responses'] for value in response))


def web_accepts(frame):
    return frame[:2] == ['EVENT', SUB]


class BroadcastWireContract(unittest.TestCase):
    def test_confirmed_and_failed_local_write_keep_the_same_envelope(self):
        stored = event_frame(['OK', EVENT_ID, True, ''])
        failed = event_frame(['OK', EVENT_ID, False, 'error: local storage unconfirmed'])
        self.assertTrue(for_local_outcome(stored))
        self.assertFalse(for_local_outcome(failed))
        self.assertEqual(stored[2]['kind'], failed[2]['kind'])
        for frame in (stored, failed):
            self.assertFalse(ios_accepts(frame))
            self.assertFalse(android_decodes(frame))
            self.assertTrue(web_accepts(frame))
        self.assertEqual(json.loads(stored[2]['content'])[0]['responses'][1],
                         json.loads(failed[2]['content'])[0]['responses'][1])

    def test_string_encoding_alone_does_not_fix_boolean_interpretation(self):
        frame = event_frame(json.dumps(['OK', EVENT_ID, False, 'blocked']))
        # Compare the string-pair format expected by Android on all relays.
        rows = json.loads(frame[2]['content'])
        rows[0]['responses'][1][1] = json.dumps(rows[0]['responses'][1][1])
        frame[2]['content'] = json.dumps(rows)
        self.assertTrue(ios_accepts(frame))
        self.assertTrue(android_decodes(frame))
        self.assertTrue(web_accepts(frame))


if __name__ == '__main__':
    unittest.main()
