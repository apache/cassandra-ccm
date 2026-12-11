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


import base64
import configparser
import io
import os
import tarfile
import threading
from collections import namedtuple
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
from six.moves import urllib

from ccmlib import common, repository
from ccmlib.cluster import Cluster
from ccmlib.dse.dse_cluster import DseCluster
from ccmlib.hcd.hcd_cluster import HcdCluster
from ccmlib.version import LooseVersion

pytestmark = pytest.mark.skipif(common.is_win(), reason='the fake distributions use a POSIX shell script')

VERSION = '6.9.0'

# what differs between the two products
Product = namedtuple('Product', 'name cluster_class script ini_file ini_section')
DSE = Product('dse', DseCluster, 'dse', '.dse.ini', 'dse_credentials')
HCD = Product('hcd', HcdCluster, 'hcd', '.hcd.ini', 'hcd_credentials')
PRODUCTS = pytest.mark.parametrize('product', [DSE, HCD], ids=lambda p: p.name)


def _distribution(product):
    """A tarball holding the smallest tree that ccm accepts as a DSE or HCD installation"""
    tarball = io.BytesIO()
    top = '{}-{}'.format(product.name, VERSION)
    with tarfile.open(fileobj=tarball, mode='w:gz') as tar:
        for directory in (top, top + '/bin', top + '/resources', top + '/resources/cassandra',
                          top + '/resources/cassandra/conf'):
            info = tarfile.TarInfo(directory)
            info.type = tarfile.DIRTYPE
            info.mode = 0o755
            tar.addfile(info)
        script = b'#!/bin/sh\necho 4.0.11\n'
        info = tarfile.TarInfo('{}/bin/{}'.format(top, product.script))
        info.size = len(script)
        info.mode = 0o755
        tar.addfile(info, io.BytesIO(script))
    return tarball.getvalue()


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append(self.headers.get('Authorization'))
        expected = self.server.credentials
        if expected is not None:
            token = base64.b64encode('{}:{}'.format(*expected).encode()).decode()
            if self.headers.get('Authorization') != 'Basic ' + token:
                self.send_response(401)
                self.send_header('WWW-Authenticate', 'Basic realm="downloads"')
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
        self.send_response(200)
        self.send_header('Content-Length', str(len(self.server.payload)))
        self.end_headers()
        self.wfile.write(self.server.payload)

    def log_message(self, *args):
        pass


class _Server(ThreadingHTTPServer):
    def __init__(self, payload, credentials):
        ThreadingHTTPServer.__init__(self, ('127.0.0.1', 0), _Handler)
        self.payload = payload
        self.credentials = credentials  # None means the downloads are not gated
        self.requests = []  # the Authorization header of every request
        self.base = 'http://127.0.0.1:{}'.format(self.server_address[1])

    def authorized_requests(self):
        return [r for r in self.requests if r is not None]


@pytest.fixture(autouse=True)
def reset_url_opener():
    yield
    # repository.__download installs a global opener when it is given credentials
    urllib.request.install_opener(None)


@pytest.fixture
def ccm_home(tmp_path, monkeypatch):
    home = tmp_path / 'ccm_home'
    home.mkdir()
    monkeypatch.setenv(common.CCM_CONFIG_DIR, str(home))
    return home


@pytest.fixture
def clusters_dir(tmp_path):
    path = tmp_path / 'clusters'
    path.mkdir()
    return str(path)


@pytest.fixture
def downloads(ccm_home, monkeypatch):
    """Starts a download server for the product and points ccm's repository configuration at it"""
    servers = []

    def start(product, credentials=None):
        server = _Server(_distribution(product), credentials)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        config = configparser.RawConfigParser()
        config.add_section('repositories')
        config.set('repositories', product.name, server.base + '/' + product.name + '-%s-bin.tar.gz')
        monkeypatch.setattr(repository, 'CCM_CONFIG', config)
        return server

    yield start
    for server in servers:
        server.shutdown()
        server.server_close()


def _options(product, **kwargs):
    values = {'configuration_yaml': None, 'opscenter': None,
              product.name + '_username': None, product.name + '_password': None,
              product.name + '_credentials_file': None}
    values.update(kwargs)
    return SimpleNamespace(**values)


def _create(product, clusters_dir, options=None):
    return product.cluster_class(clusters_dir, 'test', version=VERSION, options=options,
                                 derived_cassandra_version=LooseVersion('4.0.11'))


def _write_credentials(ccm_home, product, username, password):
    parser = configparser.RawConfigParser()
    parser.add_section(product.ini_section)
    parser.set(product.ini_section, product.name + '_username', username)
    parser.set(product.ini_section, product.name + '_password', password)
    with open(str(ccm_home / product.ini_file), 'w') as f:
        parser.write(f)


@PRODUCTS
def test_ungated_download_works_without_credentials(product, downloads, clusters_dir):
    server = downloads(product)

    cluster = _create(product, clusters_dir)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert server.authorized_requests() == []


@PRODUCTS
def test_credentials_from_options_are_sent(product, downloads, clusters_dir):
    server = downloads(product, credentials=('alice', 's3cret'))
    options = _options(product, **{product.name + '_username': 'alice', product.name + '_password': 's3cret'})

    cluster = _create(product, clusters_dir, options)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert len(server.authorized_requests()) == 1


@PRODUCTS
def test_credentials_from_default_file_are_sent(product, downloads, ccm_home, clusters_dir):
    server = downloads(product, credentials=('bob', 'file-pw'))
    _write_credentials(ccm_home, product, 'bob', 'file-pw')

    cluster = _create(product, clusters_dir)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert len(server.authorized_requests()) == 1


@PRODUCTS
def test_credentials_from_explicit_file_are_sent(product, downloads, tmp_path, clusters_dir):
    server = downloads(product, credentials=('carol', 'explicit-pw'))
    ini_home = tmp_path / 'elsewhere'
    ini_home.mkdir()
    _write_credentials(ini_home, product, 'carol', 'explicit-pw')
    options = _options(product, **{product.name + '_credentials_file': str(ini_home / product.ini_file)})

    cluster = _create(product, clusters_dir, options)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert len(server.authorized_requests()) == 1


@PRODUCTS
def test_options_take_precedence_over_file(product, downloads, ccm_home, clusters_dir):
    server = downloads(product, credentials=('alice', 's3cret'))
    _write_credentials(ccm_home, product, 'bob', 'wrong')
    options = _options(product, **{product.name + '_username': 'alice', product.name + '_password': 's3cret'})

    cluster = _create(product, clusters_dir, options)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert len(server.authorized_requests()) == 1


@PRODUCTS
def test_credentials_file_is_stored_under_the_product_name(product, ccm_home):
    _write_credentials(ccm_home, product, 'dave', 'pw')
    cluster = product.cluster_class.__new__(product.cluster_class)  # skip the download this constructor does

    cluster.load_credentials_from_file(None)

    assert getattr(cluster, product.name + '_username') == 'dave'
    assert getattr(cluster, product.name + '_password') == 'pw'


@PRODUCTS
def test_rejected_credentials_are_reported_as_an_invalid_url(product, downloads, clusters_dir):
    server = downloads(product, credentials=('alice', 's3cret'))
    options = _options(product, **{product.name + '_username': 'alice', product.name + '_password': 'wrong'})

    with pytest.raises(common.ArgumentError, match='Invalid url {}.*401'.format(server.base)):
        _create(product, clusters_dir, options)


def _cassandra_cluster(tmp_path, clusters_dir):
    install_dir = tmp_path / 'cassandra-4.0.11'
    (install_dir / 'bin').mkdir(parents=True)
    (install_dir / 'conf').mkdir()
    (install_dir / '0.version.txt').write_text('4.0.11\n')
    return Cluster(clusters_dir, 'test', install_dir=str(install_dir))


@PRODUCTS
def test_credentials_are_loaded_when_cluster_class_is_switched(product, downloads, ccm_home, tmp_path, clusters_dir):
    server = downloads(product, credentials=('eve', 'upgrade-pw'))
    _write_credentials(ccm_home, product, 'eve', 'upgrade-pw')
    cluster = _cassandra_cluster(tmp_path, clusters_dir)
    cluster.__class__ = product.cluster_class

    cluster.set_install_dir(version=VERSION)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert cluster.cassandra_version() == LooseVersion('4.0.11')
    assert len(server.authorized_requests()) == 1


@PRODUCTS
def test_ungated_download_works_when_cluster_class_is_switched(product, downloads, tmp_path, clusters_dir):
    server = downloads(product)
    cluster = _cassandra_cluster(tmp_path, clusters_dir)
    cluster.__class__ = product.cluster_class

    cluster.set_install_dir(version=VERSION)

    assert os.path.isfile(os.path.join(cluster.get_install_dir(), 'bin', product.script))
    assert cluster.cassandra_version() == LooseVersion('4.0.11')
    assert server.authorized_requests() == []


@PRODUCTS
def test_node_setup_uses_cluster_credentials(product, downloads, ccm_home):
    server = downloads(product, credentials=('frank', 'node-pw'))
    _write_credentials(ccm_home, product, 'bob', 'wrong')
    cluster = product.cluster_class.__new__(product.cluster_class)
    setattr(cluster, product.name + '_username', 'frank')
    setattr(cluster, product.name + '_password', 'node-pw')
    node_cls = product.cluster_class.getNodeClass()
    node = node_cls.__new__(node_cls)
    node.cluster = cluster

    cdir = node.node_setup(VERSION, False)

    assert os.path.isfile(os.path.join(cdir, 'bin', product.script))
    assert len(server.authorized_requests()) == 1


@PRODUCTS
def test_node_setup_loads_credentials_when_cluster_lacks_them(product, downloads, ccm_home):
    server = downloads(product, credentials=('grace', 'file-node-pw'))
    _write_credentials(ccm_home, product, 'grace', 'file-node-pw')
    node_cls = product.cluster_class.getNodeClass()
    node = node_cls.__new__(node_cls)
    node.cluster = Cluster.__new__(Cluster)

    cdir = node.node_setup(VERSION, False)

    assert os.path.isfile(os.path.join(cdir, 'bin', product.script))
    assert len(server.authorized_requests()) == 1
