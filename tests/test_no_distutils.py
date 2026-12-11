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
import subprocess
import sys

# distutils was removed in Python 3.12 and is only available afterwards through a setuptools shim
BLOCK_DISTUTILS = "import sys; sys.modules['distutils'] = None; sys.modules['distutils.version'] = None; "
MODULES = ['ccmlib', 'ccmlib.dse.dse_cluster', 'ccmlib.dse.dse_node', 'ccmlib.hcd.hcd_cluster', 'ccmlib.hcd.hcd_node']
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')


def test_ccmlib_does_not_need_distutils():
    code = BLOCK_DISTUTILS + ''.join('import {}; '.format(m) for m in MODULES)
    result = subprocess.run([sys.executable, '-W', 'ignore', '-c', code], cwd=ROOT,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)

    assert result.returncode == 0, result.stderr
