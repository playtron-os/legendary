"""
Interrupts downloads from a server on this computer and resumes them

Run with: python -m unittest discover -s tests
"""

import logging
import os
import signal
import tempfile
import time
import unittest

from datetime import datetime, timedelta, timezone
from hashlib import sha1
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import QueueListener
from multiprocessing import Pipe, Queue
from multiprocessing.shared_memory import SharedMemory
from threading import Thread
from types import SimpleNamespace
from unittest.mock import MagicMock

from legendary import cli
from legendary.downloader.mp.manager import DLManager
from legendary.downloader.mp.workers import FileWorker
from legendary.models.chunk import Chunk
from legendary.models.downloading import FileTask, WriterTask
from legendary.models.manifest import ChunkInfo, ChunkPart, FileManifest, Manifest, CDL, FML, ManifestMeta, \
    CustomFields

MIB = 1024 * 1024


class Server(ThreadingHTTPServer):
    """Serves chunks and stops answering after some of them"""

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Handler)
        self.chunks = dict()
        self.requested = []
        self.answers = None
        Thread(target=self.serve_forever, daemon=True).start()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requested.append(self.path)
        if self.server.answers is not None and len(self.server.requested) > self.server.answers:
            time.sleep(60)
            return
        data = self.server.chunks[self.path]
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


class StoppedWriter(FileWorker):
    """Gets Ctrl-C while it replaces a file"""

    def run(self):
        def stopped(rename):
            def replace(*args):
                if self.where == 'after':
                    rename(*args)
                raise KeyboardInterrupt
            return replace

        for name in ('remove', 'rename', 'replace'):
            setattr(os, name, stopped(getattr(os, name)))
        super().run()


class UnfinishedFiles(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.logging_queue = Queue()
        log = QueueListener(self.logging_queue)
        log.start()
        self.addCleanup(log.stop)
        self.server = Server()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.game = os.path.join(folder.name, 'game')
        os.mkdir(self.game)
        self.resume_file = os.path.join(folder.name, 'resume')

        # 19 whole chunks between two halves, as a file rarely starts with a chunk
        self.data = [os.urandom(MIB) for _ in range(21)]
        self.manifest = self.make_manifest({
            'big.pak': [(0, MIB // 2, MIB // 2), *((i, 0, MIB) for i in range(1, 20)), (20, 0, MIB // 2)]
        })

    def make_manifest(self, files, version='1'):
        manifest = Manifest()
        manifest.meta = ManifestMeta()
        manifest.meta.build_version = version
        manifest.chunk_data_list = CDL()
        manifest.file_manifest_list = FML()
        manifest.custom_fields = CustomFields()
        for number, data in enumerate(self.data):
            info = ChunkInfo()
            info.guid = (1, 2, 3, number + 1)
            info.sha_hash = sha1(data).digest()
            info.window_size = len(data)
            info.group_num = 0

            chunk = Chunk()
            chunk.guid = info.guid
            chunk.data = data
            raw = chunk.write()
            info.hash = chunk.hash
            info.file_size = len(raw)
            self.server.chunks['/' + info.path] = raw
            manifest.chunk_data_list.elements.append(info)

        for name, parts in files.items():
            fm = FileManifest()
            fm.filename = name
            for number, offset, size in parts:
                fm.chunk_parts.append(ChunkPart(guid=(1, 2, 3, number + 1), offset=offset, size=size))
            content = self.content(parts)
            fm.file_size = len(content)
            fm.hash = sha1(content).digest()
            manifest.file_manifest_list.elements.append(fm)
        return manifest

    def content(self, parts):
        return b''.join(self.data[number][offset:offset + size] for number, offset, size in parts)

    def path(self, name='big.pak'):
        return os.path.join(self.game, name)

    def whole(self, name='big.pak'):
        fm = self.manifest.file_manifest_list.get_file_by_path(name)
        return b''.join(self.data[cp.guid[3] - 1][cp.offset:cp.offset + cp.size] for cp in fm.chunk_parts)

    def write(self, data, name='big.pak'):
        with open(self.path(name), 'wb') as f:
            f.write(data)

    def read(self, name='big.pak'):
        with open(self.path(name), 'rb') as f:
            return f.read()

    def is_noted(self, name):
        fm = self.manifest.file_manifest_list.get_file_by_path(name)
        with open(self.resume_file) as f:
            return f'{fm.sha_hash.hex()}:{name}\n' in f

    def finished(self):
        manager = self.make_manager()
        manager.run_analysis(self.manifest)
        return manager.read_resume_file()[0]

    def make_manager(self):
        return DLManager(self.game, f'http://127.0.0.1:{self.server.server_port}', False, dict(), None,
                         resume_file=self.resume_file, max_workers=2, update_interval=0.1, max_shared_memory=64 * MIB)

    def download(self, answers=None, old_manifest=None, exitcode=0, finished=()):
        """Downloads, and interrupts that once the server stops answering. Returns the analysis and the requests"""
        self.server.requested.clear()
        self.server.answers = answers
        manager = self.make_manager()
        analysis = manager.run_analysis(self.manifest, old_manifest, read_files=True)
        manager.logging_queue = self.logging_queue
        manager.sign_pipe, _sign = Pipe()
        manager.ticket_pipe, _ticket = Pipe()
        manager.start()
        if answers is not None:
            deadline = time.time() + 30
            while len(self.server.requested) <= answers and time.time() < deadline:
                time.sleep(0.05)
            time.sleep(1)
            while time.time() < deadline and not all(map(self.is_noted, finished)):
                time.sleep(0.05)
            # as Ctrl-C does it: every process gets the signal, the helpers of multiprocessing ignore it
            for pid in self.descendants(os.getpid()):
                os.kill(pid, signal.SIGINT)
        manager.join(60)
        self.assertEqual(manager.exitcode, exitcode if answers is None else 1)
        return analysis, set(self.server.requested)

    def descendants(self, pid):
        with open(f'/proc/{pid}/task/{pid}/children') as f:
            children = [int(child) for child in f.read().split()]
        return children + [pid for child in children for pid in self.descendants(child)]

    def test_interrupted_download_keeps_its_chunks(self):
        self.download(answers=12)
        self.assertLess(os.path.getsize(self.path()), len(self.whole()))
        self.assertEqual(self.finished(), {})

        analysis, requests = self.download()

        self.assertEqual(self.read(), self.whole())
        self.assertEqual(analysis.num_files_unfinished, 1)
        # 11 whole chunks were there, the half one at the start can not be checked
        self.assertEqual(len(requests), 21 - 11)

    def test_interrupted_download_ends_with_signed_urls_left(self):
        manager = self.make_manager()
        manager.use_signed_chunk_urls = True
        manager.asset = SimpleNamespace(label_name='Live-Windows', catalog_item_id='', build_version='1',
                                        app_name='game', namespace='')
        manager.run_analysis(self.manifest)
        manager.logging_queue = self.logging_queue
        manager.ticket_pipe, ticket = Pipe()
        manager.sign_pipe, sign = Pipe()
        self.server.answers = 0
        manager.start()
        self.addCleanup(manager.kill)

        ticket.recv()
        ticket.send(dict(signedTicket='', expiresAt=(datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()))
        _, paths = sign.recv()
        # each about what a pipe holds
        sign.send({path: f'{manager.base_url}/{path}?{"s" * 60000}' for path in paths})
        deadline = time.time() + 30
        while not self.server.requested and time.time() < deadline:
            time.sleep(0.05)
        for pid in self.descendants(os.getpid()):
            os.kill(pid, signal.SIGINT)

        manager.join(20)
        self.assertEqual(manager.exitcode, 1)

    def test_only_chunks_with_the_right_hash_count(self):
        data = bytearray(self.whole()[:10 * MIB])
        data[3 * MIB] ^= 1
        self.write(data)

        _, requests = self.download()

        self.assertEqual(self.read(), self.whole())
        # 9 whole ones fit after the half one, and one of them is broken
        self.assertEqual(len(requests), 21 - 8)

    def test_other_files_are_replaced(self):
        for data in (os.urandom(5 * MIB), self.whole() + b'more'):
            self.write(data)
            analysis, requests = self.download()
            self.assertEqual(self.read(), self.whole())
            self.assertEqual(analysis.num_files_unfinished, 0)
            self.assertEqual(len(requests), 21)

    def test_complete_file_is_written_as_finished(self):
        self.write(self.whole())
        analysis, _ = self.download()
        self.assertEqual(self.read(), self.whole())
        self.assertGreater(analysis.dl_size, 0)

    def test_chunks_are_reused_across_files(self):
        # b has a chunk of a, and all that a lacks comes after it has been kept
        parts = [(i, 0, MIB) for i in range(6)]
        self.manifest = self.make_manifest({'a': parts, 'b': [parts[2], (7, 0, MIB), parts[5], (8, 0, MIB), parts[5]]})
        self.write(self.whole('a')[:4 * MIB], 'a')
        self.write(self.whole('b')[:3 * MIB], 'b')

        _, requests = self.download()

        self.assertEqual(self.read('a'), self.whole('a'))
        self.assertEqual(self.read('b'), self.whole('b'))
        self.assertEqual(len(requests), 3)

    def test_kept_chunks_need_no_disk_space(self):
        self.write(self.whole()[:15 * MIB])
        manager = DLManager(self.game, '', False, dict(), None, max_shared_memory=64 * MIB)
        self.assertEqual(manager.run_analysis(self.manifest).disk_space_delta, 5 * MIB)

    def command(self, recorded, old_manifest=None, exitcode=None, error=None):
        """
        Runs the install command, which knows the game by version `recorded` or not at all

        With `exitcode` the downloader does not run but ends with that, and with `error` the game can not be
        recorded. Returns what was recorded, and the output.
        """
        app = cli.LegendaryCLI.__new__(cli.LegendaryCLI)
        app.core = core = MagicMock()
        app.logger = cli.logger
        app.logging_queue = self.logging_queue
        app._resolve_aliases = lambda name: name
        game = core.get_game.return_value
        game.is_dlc = game.supports_cloud_saves = game.supports_mac_cloud_saves = False
        game.third_party_store = None
        game.asset_infos = {'Windows': []}
        igame = MagicMock(version=self.manifest.meta.build_version, install_tags=[])
        core.is_installed.return_value = recorded is not None
        core.get_installed_game.return_value = recorded and MagicMock(
            version=recorded, platform='Windows', namespace=None, needs_verification=False, install_tags=[])
        core.get_dlc_for_game.return_value = []
        core.get_game_tip.return_value = core.install_game.return_value = None
        core.install_game.side_effect = error
        core.lgd.config.getboolean.return_value = False
        core.lgd.config.get.return_value = None
        core.check_installation_conditions.return_value = MagicMock(warnings=set(), failures=set())

        self.server.requested.clear()
        self.server.answers = None
        manager = self.make_manager()
        analysis = manager.run_analysis(self.manifest, old_manifest, read_files=True)
        if exitcode is not None:
            manager = MagicMock(exitcode=exitcode)
        core.prepare_download.return_value = manager, analysis, igame
        args = MagicMock(app_name='game', platform='Windows', yes=True, repair_mode=False, no_install=False,
                         install_tag=None, namespace=None, file_prefix=None, file_exclude_prefix=None,
                         subparser_name='install', update_only=False, dlm_debug=False)
        logging.disable(logging.NOTSET)
        with self.assertLogs(cli.logger, logging.INFO) as logs:
            try:
                app.install_game(args)
            except SystemExit as e:
                self.assertEqual(e.code, 0)
            except OSError as e:
                self.assertIs(e, error)
        logging.disable(logging.CRITICAL)
        return [call.args[0].version for call in core.install_game.call_args_list], '\n'.join(logs.output)

    def test_only_a_finished_download_is_recorded(self):
        for exitcode in (1, -9):
            recorded, output = self.command(None, exitcode=exitcode)
            self.assertEqual(recorded, [])
            self.assertNotIn('Finished installation process', output)
            self.assertIn('Installation failed', output)

        recorded, output = self.command(None)
        self.assertEqual(recorded, ['1'])
        self.assertIn('Finished installation process', output)
        self.assertEqual(self.read(), self.whole())
        self.assertFalse(os.path.exists(self.resume_file))

    def test_install_interrupted_at_its_end_is_recorded(self):
        # by a first install, and by an update
        for before in (None, '0'):
            with self.subTest(before=before):
                self.write(self.whole())
                self.note('big.pak')

                recorded, output = self.command(before)

                self.assertEqual(recorded, ['1'])
                self.assertIn('Finished installation process', output)
                self.assertEqual(self.server.requested, [])
                self.assertFalse(os.path.exists(self.resume_file))

    def test_nothing_to_do(self):
        self.write(self.whole())
        recorded, output = self.command('1', old_manifest=self.manifest)
        self.assertEqual(recorded, [])
        self.assertIn('already up to date', output)

    def test_update_that_only_needs_old_chunks_goes_on(self):
        old = self.make_manifest({'a': [(0, 0, MIB)], 'b': [(1, 0, MIB), (2, 0, MIB)]}, '0')
        self.manifest = self.make_manifest({'a': [(3, 0, MIB)], 'b': [(2, 0, MIB), (1, 0, MIB)]})
        self.write(self.whole('a'), 'a')
        self.write(self.data[1] + self.data[2], 'b')
        self.note('a')

        recorded, output = self.command('0', old_manifest=old)

        self.assertEqual(self.read('b'), self.whole('b'))
        self.assertEqual(recorded, ['1'])
        self.assertIn('Finished installation process', output)

    def test_newer_version_after_an_interrupted_update(self):
        z = [(i, 0, MIB) for i in range(10, 18)]
        first = self.make_manifest({
            'a': [(0, 0, MIB), (1, 0, MIB), (2, 0, MIB)], 'c': [(5, 0, MIB)], 'z': [(18, 0, MIB)]}, '1')
        for name, numbers in (('a', (0, 1, 2)), ('c', (5,)), ('z', (18,))):
            self.write(b''.join(self.data[i] for i in numbers), name)
        # a has another order, c another content, and z is written over the old one
        self.manifest = self.make_manifest({
            'a': [(3, 0, MIB), (0, 0, MIB), (1, 0, MIB)], 'c': [(7, 0, MIB)], 'z': z}, '2')
        self.download(answers=5, old_manifest=first, finished=('a', 'c'))
        self.assertEqual(self.read('a'), self.whole('a'))
        self.assertEqual(self.read('c'), self.whole('c'))
        self.assertNotEqual(self.read('z')[:MIB], self.data[18])

        self.manifest = self.make_manifest({
            'a': [(1, 0, MIB), (4, 0, MIB), (2, 0, MIB)], 'c': [(5, 0, MIB)], 'z': [(18, 0, MIB), (19, 0, MIB)]}, '3')
        recorded, _ = self.command('1', old_manifest=first)

        for name in ('a', 'c', 'z'):
            self.assertEqual(self.read(name), self.whole(name), name)
        self.assertEqual(sorted(os.listdir(self.game)), ['a', 'c', 'z'])
        self.assertEqual(recorded, ['3'])

    def test_newer_version_after_an_update_that_was_not_recorded(self):
        # the shared chunk is somewhere else in each version
        def files(first, names=('a', 'b', 'c')):
            return {name: [(first + i, 0, MIB), (i, 0, MIB)] for i, name in enumerate(names)}

        first = self.make_manifest({name: parts[::-1] for name, parts in files(3).items()}, '1')
        self.manifest = first
        for name in 'abc':
            self.write(self.whole(name), name)
        self.manifest = self.make_manifest(files(6), '2')
        self.command('1', old_manifest=first, error=OSError('No space left on device'))
        for name in 'abc':
            self.assertEqual(self.read(name), self.whole(name))

        self.manifest = self.make_manifest({name: [(12, 0, MIB), *parts] for name, parts in files(9).items()}, '3')
        recorded, _ = self.command('1', old_manifest=first)

        for name in 'abc':
            self.assertEqual(self.read(name), self.whole(name), name)
        self.assertEqual(recorded, ['3'])
        self.assertFalse(os.path.exists(self.resume_file))

    def test_newer_version_after_an_update_by_an_older_legendary(self):
        # which notes nothing but the files that are finished
        first = self.make_manifest({
            'same': [(0, 0, MIB)], 'noted': [(1, 0, MIB)], 'replaced': [(2, 0, MIB), (3, 0, MIB)],
            'back': [(4, 0, MIB)], 'old': [(5, 0, MIB), (6, 0, MIB)]}, '1')
        self.manifest = first
        for name in ('same', 'old'):
            self.write(self.whole(name), name)
        self.manifest = self.make_manifest({
            'same': [(0, 0, MIB)], 'noted': [(7, 0, MIB)], 'replaced': [(8, 0, MIB), (2, 0, MIB)],
            'back': [(9, 0, MIB)], 'old': [(10, 0, MIB), (5, 0, MIB)]}, '2')
        for name in ('noted', 'replaced', 'back'):
            self.write(self.whole(name), name)
        self.note('noted')

        self.manifest = self.make_manifest({
            'same': [(0, 0, MIB)], 'noted': [(7, 0, MIB)], 'replaced': [(3, 0, MIB), (2, 0, MIB), (11, 0, MIB)],
            'back': [(4, 0, MIB)], 'old': [(12, 0, MIB), (5, 0, MIB)]}, '3')
        recorded, _ = self.command('1', old_manifest=first)

        for name in ('same', 'noted', 'replaced', 'back', 'old'):
            self.assertEqual(self.read(name), self.whole(name), name)
        # what is right is not downloaded again, and the old version is still read from where it is
        self.assertEqual(len(set(self.server.requested)), 4)
        self.assertEqual(recorded, ['3'])

    def test_newer_version_after_an_update_without_notes(self):
        first = self.make_manifest({'a': [(0, 0, MIB), (1, 0, MIB), (2, 0, MIB)], 'b': [(3, 0, MIB), (4, 0, MIB)]}, '1')
        self.manifest = self.make_manifest({
            'a': [(12, 0, MIB), (1, 0, MIB), (0, 0, MIB)], 'b': [(13, 0, MIB), (3, 0, MIB)]}, '3')
        # a is what version 2 left: half a file without a resume file, or a whole one with an empty resume file
        for written in (2, 3):
            with self.subTest(written=written):
                self.write(b''.join(self.data[6:6 + written]), 'a')
                self.write(self.data[3] + self.data[4], 'b')
                if written == 3:
                    open(self.resume_file, 'w').close()

                recorded, _ = self.command('1', old_manifest=first)

                for name in ('a', 'b'):
                    self.assertEqual(self.read(name), self.whole(name), name)
                self.assertEqual(sorted(os.listdir(self.game)), ['a', 'b'])
                # b still takes a chunk from the old version
                self.assertEqual(len(self.server.requested), 4)
                self.assertEqual(recorded, ['3'])

    def test_interrupted_update_without_shared_chunks_keeps_its_chunks(self):
        old = self.make_manifest({'a': [(20, 0, MIB)]}, '0')
        self.manifest = self.make_manifest({'a': [(i, 0, MIB) for i in range(12)]})
        self.write(self.data[20], 'a')
        self.download(answers=7, old_manifest=old)

        _, requests = self.download(old_manifest=old)

        self.assertEqual(self.read('a'), self.whole('a'))
        self.assertLess(len(requests), 12)

    def test_same_version_again_after_removing_it(self):
        files = {'a': [(i, 0, MIB) for i in range(6)], 'b': [(i, 0, MIB) for i in range(6, 16)]}
        old = self.make_manifest({name: [(20, 0, MIB)] for name in files}, '0')
        self.manifest = self.make_manifest(files, '1')
        for before in ('install', 'update', 'older legendary'):
            with self.subTest(before=before):
                if before == 'update':
                    for name in files:
                        self.write(self.data[20], name)
                self.download(answers=9, old_manifest=old if before == 'update' else None, finished=('a',))
                if before == 'older legendary':
                    self.note('a')
                for name in os.listdir(self.game):
                    os.remove(self.path(name))

                if before == 'older legendary':
                    self.write(self.whole('a')[:2 * MIB], 'a')
                else:
                    self.download(answers=3)
                self.assertLess(os.path.getsize(self.path('a')), 6 * MIB)
                recorded, _ = self.command(None)

                for name in files:
                    self.assertEqual(self.read(name), self.whole(name), name)
                    os.remove(self.path(name))
                self.assertEqual(recorded, ['1'])

    def test_resume_file_of_several_versions(self):
        text = ('version:2\nwriting:a\nhash2:a\nwriting:b\nversion:3\nwriting:a\nhash3:a\nwriting:c\n'
                'version:3\nwriting:c\nhash3:c\nhash3:d\nwriting:d\n')
        manager = self.make_manager()
        for start in ('', 'hash1:e\n'):
            with open(self.resume_file, 'w') as f:
                f.write(start + text)
            for version, finished, others in (('3', {'a': 'hash3', 'c': 'hash3'}, {'a', 'b'}),
                                              ('2', {}, {'a', 'c', 'd'}), ('1', {}, {'a', 'b', 'c', 'd'})):
                manager.version = version
                self.assertEqual(manager.read_resume_file(), (finished, others, not start))

    def make_update(self, shared):
        """An update of a from 2 to 4 MiB. Returns the old manifest"""
        old = self.make_manifest({'a': [(0, 0, MIB), (1, 0, MIB)]})
        self.manifest = self.make_manifest({'a': [(2, 0, MIB), (3, 0, MIB), (1 if shared else 5, 0, MIB), (4, 0, MIB)]})
        return old

    def test_update_without_the_old_file(self):
        # versions that removed the old file before they renamed the new one could stop in between
        for shared, kept in ((True, 4 * MIB), (True, 2 * MIB + 5), (True, 0), (False, 4 * MIB), (False, 2 * MIB + 5),
                             (False, 5)):
            with self.subTest(shared=shared, kept=kept):
                old = self.make_update(shared)
                if os.path.exists(self.path('a')):
                    os.remove(self.path('a'))
                self.write(self.whole('a')[:kept], 'a.tmp')
                if shared:  # with and without a resume file
                    self.note('a')

                _, requests = self.download(old_manifest=old)

                self.assertEqual(self.read('a'), self.whole('a'))
                self.assertEqual(os.listdir(self.game), ['a'])
                self.assertEqual(len(requests), max(1, 4 - kept // MIB))

    def note(self, name):
        fm = self.manifest.file_manifest_list.get_file_by_path(name)
        with open(self.resume_file, 'w') as f:
            f.write(f'{fm.sha_hash.hex()}:{name}\n')

    def test_update_that_was_not_renamed_yet(self):
        # noted as finished by an older version
        for shared in (True, False):
            with self.subTest(shared=shared):
                old = self.make_update(shared)
                self.write(self.data[0] + self.data[1], 'a')
                self.write(self.whole('a'), 'a.tmp')
                self.note('a')

                self.download(old_manifest=old)

                self.assertEqual(self.read('a'), self.whole('a'))
                self.assertEqual(os.listdir(self.game), ['a'])

    def test_update_that_was_renamed_but_not_noted(self):
        # the shared chunk is somewhere else in the new version, so reading it from there would break the file
        old = self.make_update(True)
        self.write(self.whole('a'), 'a')

        _, requests = self.download(old_manifest=old)

        self.assertEqual(self.read('a'), self.whole('a'))
        self.assertEqual(len(requests), 0)

    def test_old_version_of_the_same_size_is_updated(self):
        # the new version has the bytes of the old one in its first MiB, but as a chunk of its own
        self.data[3] = self.data[0]
        old = self.make_manifest({'a': [(0, 0, MIB), (1, 0, MIB), (2, 0, MIB)]})
        self.manifest = self.make_manifest({'a': [(3, 0, MIB), (2, 0, MIB), (1, 0, MIB)]})
        self.write(b''.join(self.data[:3]), 'a')

        self.download(old_manifest=old)

        self.assertEqual(self.read('a'), self.whole('a'))

    def test_interrupted_rename_leaves_a_whole_file(self):
        """Stops the real writer right where it replaces the file"""
        old = self.make_update(True)
        self.write(self.data[0] + self.data[1], 'a')
        manager = DLManager(self.game, '', False, dict(), None, max_shared_memory=64 * MIB)
        manager.run_analysis(self.manifest, old)
        rename = next(task for task in manager.tasks if isinstance(task, FileTask) and task.old_file)
        for where in ('before', 'after'):
            with self.subTest(where=where):
                self.write(b'old', 'a')
                self.write(b'new', 'a.tmp')
                shm = SharedMemory(create=True, size=1)
                self.addCleanup(shm.unlink)
                self.addCleanup(shm.close)
                tasks, results = Queue(), Queue()
                tasks.put(WriterTask(**rename.__dict__))
                writer = StoppedWriter(tasks, results, self.game, shm.name, logging_queue=self.logging_queue)
                writer.where = where
                writer.start()
                writer.join(30)
                self.assertEqual(self.read('a'), b'old' if where == 'before' else b'new')
                self.assertEqual(os.path.exists(self.path('a.tmp')), where == 'before')

    def test_failed_write_is_told_and_leaves_the_old_version(self):
        old = self.make_update(True)
        self.write(self.data[0] + self.data[1], 'a')
        # b reads a chunk that a should have by then
        self.manifest = self.make_manifest({'a': [(2, 0, MIB), (3, 0, MIB), (1, 0, MIB)], 'b': [(3, 0, MIB)]})
        # a full disk, for whoever writes to this file
        os.symlink('/dev/full', self.path('a.tmp'))

        self.download(old_manifest=old, exitcode=1)

        self.assertEqual(self.read('a'), self.data[0] + self.data[1])
        self.assertEqual(self.finished(), {})

        os.remove(self.path('a.tmp'))
        self.download(old_manifest=old)
        self.assertEqual(self.read('a'), self.whole('a'))
        self.assertEqual(self.read('b'), self.whole('b'))

    def test_interrupted_update_keeps_its_chunks(self):
        old = self.make_manifest({'a': [(0, 0, MIB), (1, 0, MIB)]})
        self.manifest = self.make_manifest({'a': [(2, 0, MIB), (3, 0, MIB), (1, 0, MIB), (4, 0, MIB)]})
        old_content = self.data[0] + self.data[1]
        self.write(old_content, 'a')
        self.write(self.data[2] + b'cut off', 'a.tmp')

        _, requests = self.download(old_manifest=old)

        self.assertEqual(self.read('a'), self.whole('a'))
        self.assertFalse(os.path.exists(self.path('a.tmp')))
        self.assertEqual(len(requests), 2)


if __name__ == '__main__':
    unittest.main()
