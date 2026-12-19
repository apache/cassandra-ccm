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


import pytest

import ccmlib  # registers the DSE and HCD extensions
from ccmlib.cmds.cluster_cmds import ClusterAddCmd

ARGS = ['-i', '127.0.0.2', '-j', '7200', '-d', 'dc1', 'node2']


@pytest.mark.parametrize('flag,dest', [('--dse', 'dse_node'), ('--hcd', 'hcd_node')])
def test_add_accepts_the_cluster_type_flags(flag, dest):
    parser = ClusterAddCmd().get_parser()

    options, args = parser.parse_args([flag] + ARGS)

    assert args == ['node2']
    assert options.itfs == '127.0.0.2'
    assert getattr(options, dest)


def test_add_without_a_cluster_type_flag_is_unchanged():
    options, args = ClusterAddCmd().get_parser().parse_args(ARGS)

    assert args == ['node2']
    assert not options.dse_node
    assert not options.hcd_node


@pytest.mark.parametrize('flags,expected', [([], '0'), (['-r', '5005'], '5005')])
def test_add_enables_remote_debugging_only_when_requested(flags, expected):
    options, _ = ClusterAddCmd().get_parser().parse_args(flags + ARGS)

    assert options.remote_debug_port == expected
