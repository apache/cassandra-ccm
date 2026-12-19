# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


import os
import unittest
from mock import patch

from ccmlib.version import LooseVersion

from ccmlib import common
from . import TEST_DIR, ccmtest


class TestCommon(ccmtest.Tester):

    @patch('ccmlib.common.is_win', return_value=True)
    @patch.dict(os.environ, {'PATH': TEST_DIR})
    def test_windows_ant_launchers(self, mock_is_win):
        for launcher in ('ant.bat', 'ant.exe'):
            path = os.path.join(TEST_DIR, launcher)
            with open(path, 'w'):
                pass
            try:
                os.chmod(path, 0o755)
                common.check_win_requirements()
                self.assertEqual(common.platform_binary('ant'), os.path.abspath(path))
            finally:
                os.remove(path)
        self.assertEqual(common.platform_binary('nodetool'), 'nodetool.bat')

    @patch('ccmlib.common.is_win', return_value=True)
    @patch.dict(os.environ, {'PATH': ''})
    def test_windows_requires_ant(self, mock_is_win):
        with self.assertRaises(SystemExit):
            common.check_win_requirements()

    def test_normalize_interface(self):
        normalized = common.normalize_interface(('::1', 9042))
        self.assertEqual(normalized, ('0:0:0:0:0:0:0:1', 9042))

        normalized = common.normalize_interface(('127.0.0.1', 9042))
        self.assertEqual(normalized, ('127.0.0.1', 9042))

        normalized = common.normalize_interface(('fe80::3e15:c2ff:fed3:db74%en0', 9042))
        self.assertEqual(normalized, ('fe80:0:0:0:3e15:c2ff:fed3:db74%en0', 9042))

        normalized = common.normalize_interface(('fe80::1%lo0', 9042))
        self.assertEqual(normalized, ('fe80:0:0:0:0:0:0:1%lo0', 9042))

        normalized = common.normalize_interface(('fd6d:404d:54cb::1', 9042))
        self.assertEqual(normalized, ('fd6d:404d:54cb:0:0:0:0:1', 9042))

    @patch('ccmlib.common.is_win')
    def test_is_modern_windows_install(self, mock_is_win):
        mock_is_win.return_value = True
        self.assertTrue(common.is_modern_windows_install(2.1))
        self.assertTrue(common.is_modern_windows_install('2.1'))
        self.assertTrue(common.is_modern_windows_install(LooseVersion('2.1')))

        self.assertTrue(common.is_modern_windows_install(3.12))
        self.assertTrue(common.is_modern_windows_install('3.12'))
        self.assertTrue(common.is_modern_windows_install(LooseVersion('3.12')))

        self.assertFalse(common.is_modern_windows_install(1.0))
        self.assertFalse(common.is_modern_windows_install('1.0'))
        self.assertFalse(common.is_modern_windows_install(LooseVersion('1.0')))

    def test_merge_configuration(self):
        # test for merging dict val in key, value pair
        dict0 = dict1 = {'key': {'val1': True}}
        dict2 = {'key': {'val2': False}}

        for k, v in dict2.items():
            dict0[k].update(v)

        self.assertEqual(common.merge_configuration(dict1, dict2), dict0)

        # test for merging str val in key, value pair
        dict0 = dict1 = {'key': 'val1'}
        dict2 = {'key': 'val2'}

        for k, v in dict2.items():
            dict0[k] = v

        self.assertEqual(common.merge_configuration(dict1, dict2), dict0)

    def test_get_jdk_version(self):
        v8u152 = """java version "1.8.0_152"
                 Java(TM) SE Runtime Environment (build 1.8.0_152-b16)
                 Java HotSpot(TM) 64-Bit Server VM (build 25.152-b16, mixed mode)
                 """
        # Since Java 9, the version string syntax changed.
        # Most relevant change is that trailing .0's are omitted. I.e. Java "9.0.0"
        # version string is not "9.0.0" but just "9".
        v900 = """java version "9"
               Java(TM) SE Runtime Environment (build 9+1)
               Java HotSpot(TM) 64-Bit Server VM (build 9+1, mixed mode)
               """
        v901 = """java version "9.0.1"
               Java(TM) SE Runtime Environment (build 9.0.1+11)
               Java HotSpot(TM) 64-Bit Server VM (build 9.0.1+11, mixed mode)
               """
        # 10-internal, just to have an internal (local) build in here
        v10_int = """openjdk version "10-internal"
                  OpenJDK Runtime Environment (build 10-internal+0-adhoc.jenkins.openjdk-shenandoah-jdk10-release)
                  OpenJDK 64-Bit Server VM (build 10-internal+0-adhoc.jenkins.openjdk-shenandoah-jdk10-release, mixed mode)
                  """
        v1000 = """java version "10"
                Java(TM) SE Runtime Environment (build 9+1)
                Java HotSpot(TM) 64-Bit Server VM (build 9+1, mixed mode)
                """
        v1001 = """java version "10.0.1"
                Java(TM) SE Runtime Environment (build 10.0.1+11)
                Java HotSpot(TM) 64-Bit Server VM (build 10.0.1+11, mixed mode)
                """

        self.assertEqual(common._get_jdk_version(v8u152), "1.8")
        self.assertEqual(common._get_jdk_version(v900), "9.0")
        self.assertEqual(common._get_jdk_version(v901), "9.0")
        self.assertEqual(common._get_jdk_version(v10_int), "10.0")
        self.assertEqual(common._get_jdk_version(v1000), "10.0")
        self.assertEqual(common._get_jdk_version(v1001), "10.0")

if __name__ == '__main__':
    unittest.main()
