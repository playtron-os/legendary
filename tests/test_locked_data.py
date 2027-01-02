"""
Looks at a file the moment its lock is free

Run with: python -m unittest discover -s tests
"""

import json
import os
import tempfile
import unittest

from unittest.mock import patch

from filelock import FileLock

from legendary.lfs.utils import LockedJSONData


class LockedData(unittest.TestCase):
    def test_a_change_is_saved_before_the_lock_is_free(self):
        release = FileLock.release
        old, new = dict(refresh_token='old'), dict(refresh_token='new')

        for change, expected in ((lambda lock: setattr(lock, 'data', new), new), (LockedJSONData.clear, None)):
            with self.subTest(expected=expected), tempfile.TemporaryDirectory() as folder:
                path = os.path.join(folder, 'user.json')
                with open(path, 'w') as f:
                    json.dump(old, f)
                seen = []

                # What a process that waits for the lock reads
                def release_and_look(lock, *args, **kwargs):
                    was_locked = lock.is_locked
                    release(lock, *args, **kwargs)
                    if not was_locked:
                        return
                    if os.path.exists(path):
                        with open(path) as f:
                            seen.append(json.load(f))
                    else:
                        seen.append(None)

                with patch.object(FileLock, 'release', release_and_look):
                    with LockedJSONData(path) as lock:
                        change(lock)

                self.assertEqual(seen, [expected])


if __name__ == '__main__':
    unittest.main()
