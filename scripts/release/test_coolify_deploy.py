import importlib.util
from pathlib import Path
import unittest
from unittest.mock import Mock


spec = importlib.util.spec_from_file_location('coolify', Path(__file__).with_name('coolify-deploy.py'))
coolify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(coolify)


class PinTest(unittest.TestCase):
    def test_production_requires_existing_exact_pin_and_disabled_alternate_triggers(self):
        app, target, _, _ = self.fixture()
        client = Mock()
        for preview, pin, reason in ((True, 'a' * 40, 'preview deployments'),
                                     (False, 'HEAD', 'pin needs reconciliation')):
            client.request.reset_mock()
            client.request.return_value = dict(
                app, git_commit_sha=pin,
                settings={'is_auto_deploy_enabled': False, 'is_preview_deployments_enabled': preview},
            )
            with self.assertRaisesRegex(ValueError, reason):
                coolify.deploy(client, app['uuid'], app['git_repository'], app['git_branch'],
                               'a' * 40, target, 'runtime', production=True)
            self.assertEqual(['GET'], [call.args[0] for call in client.request.call_args_list])

    def fixture(self):
        app = {'uuid': 'fixture-app', 'git_repository': 'fixture/worker',
               'git_branch': 'staging', 'build_pack': 'dockercompose', 'git_commit_sha': 'HEAD',
               'settings': {'is_auto_deploy_enabled': False}}
        target = 'b' * 40
        deploy = {'deployments': [{'resource_uuid': app['uuid'], 'deployment_uuid': 'fixture-deployment'}]}
        job = {'deployment_uuid': 'fixture-deployment', 'commit': target, 'status': 'queued'}
        return app, target, deploy, job

    def run_fixture(self, client, app, target):
        return coolify.deploy(client, app['uuid'], app['git_repository'], app['git_branch'],
                              'a' * 40, target, 'runtime', sleep=lambda _: None)

    def test_exact_pin_and_job_confirmation(self):
        app, target, accepted, job = self.fixture()
        pinned = dict(app, git_commit_sha=target)
        client = Mock()
        client.request.side_effect = [app, {'uuid': app['uuid']}, pinned, accepted, {'deployments': [job]},
                                      {'deployments': [dict(job, status='finished')]}, pinned]
        result = self.run_fixture(client, app, target)
        self.assertEqual({'deployment_uuid': 'fixture-deployment', 'source': target, 'status': 'finished'}, result)
        self.assertEqual(['GET', 'PATCH', 'GET', 'POST', 'GET', 'GET', 'GET'],
                         [call.args[0] for call in client.request.call_args_list])
        self.assertEqual({'git_commit_sha': target}, client.request.call_args_list[1].args[2])
        self.assertEqual('/deployments/applications/fixture-app?take=1', client.request.call_args_list[4].args[1])

    def test_unmatched_pin_and_auto_deploy_block_enqueue(self):
        app, target, _, _ = self.fixture()
        client = Mock()
        client.request.return_value = dict(app, settings={'is_auto_deploy_enabled': True})
        with self.assertRaisesRegex(ValueError, 'webhook still owns'):
            self.run_fixture(client, app, target)
        client.request.side_effect = [app, {'uuid': app['uuid']}, app]
        with self.assertRaisesRegex(ValueError, 'did not confirm the requested release pin'):
            self.run_fixture(client, app, target)
        self.assertNotIn('POST', [call.args[0] for call in client.request.call_args_list])

    def test_wrong_job_commit_stops_without_another_post(self):
        app, target, accepted, job = self.fixture()
        client = Mock()
        client.request.side_effect = [app, {'uuid': app['uuid']}, dict(app, git_commit_sha=target), accepted,
                                      {'deployments': [dict(job, commit='a' * 40, status='finished')]}]
        with self.assertRaisesRegex(ValueError, 'different application or source'):
            self.run_fixture(client, app, target)
        self.assertEqual(1, sum(call.args[0] == 'POST' for call in client.request.call_args_list))

    def test_newest_deployment_must_be_the_accepted_receipt(self):
        app, target, accepted, job = self.fixture()
        client = Mock()
        client.request.side_effect = [app, {'uuid': app['uuid']}, dict(app, git_commit_sha=target), accepted,
                                      {'deployments': [dict(job, deployment_uuid='foreign-deployment')]}]
        with self.assertRaisesRegex(ValueError, 'different application or source'):
            self.run_fixture(client, app, target)
        self.assertEqual(1, sum(call.args[0] == 'POST' for call in client.request.call_args_list))


if __name__ == '__main__':
    unittest.main()
