#!/usr/bin/env python3

"""
Checks the packaging configuration.

run this as
$ python3 unittests/test_packaging.py
"""

import os, sys, unittest, configparser

try:
    import tomllib
except ImportError:  # Python < 3.11
    tomllib = None

srcdir = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))


def _packages_on_disk():
    " the dotted names of the directories with an __init__.py under coldoc_tasks/ "
    ret = set()
    for root, dirs, files in os.walk(os.path.join(srcdir, 'coldoc_tasks')):
        dirs[:] = [d for d in dirs if d != '__pycache__']
        if '__init__.py' in files:
            ret.add(os.path.relpath(root, srcdir).replace(os.sep, '.'))
    return ret


class TestPackaging(unittest.TestCase):

    @unittest.skipIf(tomllib is None, 'needs tomllib (Python >= 3.11)')
    def test_packages_are_listed_as_dotted_names(self):
        # setuptools warns "Package 'coldoc_tasks/management.commands' is absent
        # from the `packages` configuration ... would be ignored" when the
        # packages are given as paths: then `manage.py coldoc_tasks` may be lost
        with open(os.path.join(srcdir, 'pyproject.toml'), 'rb') as f:
            pyproject = tomllib.load(f)
        packages = pyproject.get('tool', {}).get('setuptools', {}).get('packages')
        self.assertIsInstance(packages, list, 'pyproject.toml: no [tool.setuptools] packages')
        self.assertEqual(set(packages), _packages_on_disk())
        for p in packages:
            self.assertNotIn('/', p)

    def test_setup_cfg_does_not_list_packages_as_paths(self):
        cfg = os.path.join(srcdir, 'setup.cfg')
        if not os.path.exists(cfg):
            return
        c = configparser.ConfigParser()
        c.read(cfg)
        packages = c.get('options', 'packages', fallback='')
        self.assertNotIn('/', packages)


if __name__ == '__main__':
    unittest.main()
