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
from types import SimpleNamespace

import pytest

from ccmlib import common
from ccmlib.hcd.hcd_cluster import HcdCluster
from ccmlib.hcd.hcd_node import get_hcd_home
from ccmlib.version import LooseVersion

pytestmark = pytest.mark.skipif(common.is_win(), reason='the fake distribution uses a POSIX shell script')

HCD_ENV_SH = '# comment\n# This is here so the installer can force set HCD_HOME\n# more\n'
CASSANDRA_YAML = 'cluster_name: Test\nnum_tokens: 16\nseed_provider:\n- class_name: x\n  parameters:\n  - seeds: 127.0.0.1\n'
CASSANDRA_ENV_SH = 'JVM_OPTS="$JVM_OPTS -Dcassandra.jmx.local.port=$JMX_PORT"\n'
LOGBACK = '<configuration><root level="INFO"></root></configuration>\n'


def _write(path, content='', mode=None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        f.write(content)
    if mode:
        os.chmod(path, mode)


def _hcd_home(root):
    """Lays out what HCD ships in its binary tarball, which is also what a source build puts under its home"""
    _write(os.path.join(root, 'bin', 'hcd'), '#!/bin/sh\necho 5.0.7\n', 0o755)
    _write(os.path.join(root, 'bin', 'hcd-env.sh'), HCD_ENV_SH)
    _write(os.path.join(root, 'bin', 'nodetool'), '#!/bin/sh\n', 0o755)
    _write(os.path.join(root, 'lib', 'hcd-core-2.0.8.jar'))  # how ccm finds the version of a distribution
    _write(os.path.join(root, 'resources', 'hcd', 'conf', 'hcd.yaml'), 'a: b\n')
    cassandra = os.path.join(root, 'resources', 'cassandra')
    _write(os.path.join(cassandra, 'conf', 'cassandra.yaml'), CASSANDRA_YAML)
    _write(os.path.join(cassandra, 'conf', 'cassandra-env.sh'), CASSANDRA_ENV_SH)
    _write(os.path.join(cassandra, 'conf', 'logback.xml'), LOGBACK)
    _write(os.path.join(cassandra, 'conf', 'cassandra-rackdc.properties'), 'dc=dc1\nrack=rack1\n')
    _write(os.path.join(cassandra, 'bin', 'cassandra'), '#!/bin/sh\n', 0o755)
    _write(os.path.join(cassandra, 'bin', 'nodetool'), '#!/bin/sh\n', 0o755)
    _write(os.path.join(cassandra, 'tools', 'bin', 'cassandra-stress'), '#!/bin/sh\n', 0o755)


@pytest.fixture
def install_dir(tmp_path):
    path = str(tmp_path / 'hcd-2.0.8')
    _hcd_home(path)
    return path


@pytest.fixture
def cluster(tmp_path, install_dir, monkeypatch):
    monkeypatch.setenv(common.CCM_CONFIG_DIR, str(tmp_path / 'ccm_home'))
    clusters = tmp_path / 'clusters'
    clusters.mkdir()
    return HcdCluster(str(clusters), 'test', install_dir=install_dir, derived_cassandra_version=LooseVersion('5.0.7'))


def test_home_of_a_binary_distribution_is_the_install_dir(install_dir):
    assert get_hcd_home(install_dir) == install_dir


def test_home_of_a_source_build_is_the_build_output(install_dir):
    built = os.path.join(install_dir, 'distribution', 'hcd', 'target', 'hcd')
    os.makedirs(built)

    assert get_hcd_home(install_dir) == built


def test_node_can_be_added_to_a_binary_distribution(cluster, install_dir):
    node = cluster.create_node('node2', False, ('127.0.0.2', 9160), ('127.0.0.2', 7000), '7200', '0', None,
                               binary_interface=('127.0.0.2', 9042))

    node_path = node.get_path()
    assert os.path.isfile(os.path.join(node_path, 'resources', 'cassandra', 'conf', 'cassandra.yaml'))
    assert os.path.isfile(os.path.join(node_path, 'resources', 'hcd', 'conf', 'hcd.yaml'))
    assert os.path.isfile(os.path.join(node_path, 'resources', 'cassandra', 'bin', 'cassandra'))
    assert os.path.isfile(os.path.join(node_path, 'resources', 'cassandra', 'tools', 'bin', 'cassandra-stress'))
    assert os.path.isfile(os.path.join(node_path, 'bin', 'hcd-env.sh'))


def test_hcd_home_is_exported_to_the_node_scripts(cluster, install_dir):
    node = cluster.create_node('node2', False, ('127.0.0.2', 9160), ('127.0.0.2', 7000), '7200', '0', None,
                               binary_interface=('127.0.0.2', 9042))

    with open(os.path.join(node.get_path(), 'bin', 'hcd-env.sh')) as f:
        assert 'HCD_HOME={}\nexport HCD_HOME\n'.format(install_dir) in f.read()


def test_node_environment_and_tools_point_into_a_binary_distribution(cluster, install_dir):
    node = cluster.create_node('node2', False, ('127.0.0.2', 9160), ('127.0.0.2', 7000), '7200', '0', None,
                               binary_interface=('127.0.0.2', 9042))

    env = node.make_hcd_env(install_dir, node.get_path())
    assert env['HCD_HOME'] == install_dir
    assert env['CASSANDRA_HOME'] == os.path.join(install_dir, 'resources', 'cassandra')
    assert node.get_install_cassandra_root() == os.path.join(install_dir, 'resources', 'cassandra')
    assert node.get_tool('nodetool') == os.path.join(install_dir, 'resources', 'cassandra', 'bin', 'nodetool')
    assert node.get_launch_bin() == os.path.join(node.get_path(), 'bin', 'hcd')
    assert os.path.isfile(node.get_launch_bin())


def test_cluster_options_reach_the_base_cluster(tmp_path, install_dir, monkeypatch):
    """`ccm create --hcd --install-dir` passes options but no derived version: neither may end up in the other's place"""
    monkeypatch.setenv(common.CCM_CONFIG_DIR, str(tmp_path / 'ccm_home'))
    clusters = tmp_path / 'clusters'
    clusters.mkdir()
    options = SimpleNamespace(configuration_yaml='cassandra_latest.yaml', hcd_credentials_file=None,
                              hcd_username=None, hcd_password=None)

    cluster = HcdCluster(str(clusters), 'test', install_dir=install_dir, options=options)

    assert cluster.configuration_yaml == 'cassandra_latest.yaml'
    assert cluster.version() == LooseVersion('2.0.8')
