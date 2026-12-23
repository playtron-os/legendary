"""
What the command line says about a downloader that did not finish
"""

import logging
import unittest

from unittest.mock import MagicMock, patch

from legendary import cli


class FailedDownload(unittest.TestCase):
    def install(self, exitcode):
        app = cli.LegendaryCLI.__new__(cli.LegendaryCLI)
        app.core = core = MagicMock()
        app.logger = cli.logger
        app.logging_queue = None
        app._resolve_aliases = lambda name: name
        game = core.get_game.return_value
        game.is_dlc = game.supports_cloud_saves = game.supports_mac_cloud_saves = False
        game.third_party_store = None
        game.asset_infos = {'Windows': []}
        core.is_installed.return_value = False
        core.get_installed_game.return_value = None
        core.get_dlc_for_game.return_value = []
        core.get_game_tip.return_value = None
        core.install_game.return_value = None
        core.lgd.config.getboolean.return_value = False
        core.lgd.config.get.return_value = None
        downloader, analysis, igame = MagicMock(exitcode=exitcode), MagicMock(), MagicMock()
        analysis.dl_size = analysis.uncompressed_dl_size = analysis.install_size = 1
        analysis.reuse_size = analysis.unchanged = 0
        core.prepare_download.return_value = downloader, analysis, igame
        core.check_installation_conditions.return_value = MagicMock(warnings=set(), failures=set())
        args = MagicMock(app_name='game', platform='Windows', yes=True, repair_mode=False, no_install=False,
                         install_tag=None, namespace=None, file_prefix=None, file_exclude_prefix=None,
                         subparser_name='install', update_only=False, skip_sdl=True,
                         disable_sdl=False, reset_sdl=False)
        with patch.object(cli, 'sdl_prompt', MagicMock()), \
                self.assertLogs(cli.logger, logging.INFO) as logs:
            app.install_game(args)
        return core.install_game.called, '\n'.join(logs.output)

    def test_only_a_finished_download_is_installed(self):
        installed, output = self.install(0)
        self.assertTrue(installed)
        self.assertIn('Finished installation process', output)

        for exitcode in (1, -9):
            installed, output = self.install(exitcode)
            self.assertFalse(installed)
            self.assertNotIn('Finished installation process', output)
            self.assertIn('Installation failed', output)


if __name__ == '__main__':
    unittest.main()
