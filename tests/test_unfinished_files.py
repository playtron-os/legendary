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

from hashlib import sha1
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import QueueListener
from multiprocessing import Pipe, Queue
from threading import Thread

from legendary.downloader.mp.manager import DLManager
from legendary.models.chunk import Chunk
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

    def make_manifest(self, files):
        manifest = Manifest()
        manifest.meta = ManifestMeta()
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

    def download(self, answers=None, old_manifest=None):
        """Downloads, and interrupts that once the server stops answering. Returns the analysis and the requests"""
        self.server.requested.clear()
        self.server.answers = answers
        manager = DLManager(self.game, f'http://127.0.0.1:{self.server.server_port}', False, dict(), None,
                            resume_file=self.resume_file, max_workers=2, update_interval=0.1,
                            max_shared_memory=64 * MIB)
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
            # as Ctrl-C does it: every process gets the signal, the helpers of multiprocessing ignore it
            for pid in self.descendants(os.getpid()):
                os.kill(pid, signal.SIGINT)
        manager.join(60)
        self.assertIsNotNone(manager.exitcode)
        return analysis, set(self.server.requested)

    def descendants(self, pid):
        with open(f'/proc/{pid}/task/{pid}/children') as f:
            children = [int(child) for child in f.read().split()]
        return children + [pid for child in children for pid in self.descendants(child)]

    def test_interrupted_download_keeps_its_chunks(self):
        self.download(answers=12)
        self.assertLess(os.path.getsize(self.path()), len(self.whole()))
        self.assertFalse(os.path.exists(self.resume_file))

        analysis, requests = self.download()

        self.assertEqual(self.read(), self.whole())
        self.assertEqual(analysis.num_files_unfinished, 1)
        # 11 whole chunks were there, the half one at the start can not be checked
        self.assertEqual(len(requests), 21 - 11)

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
