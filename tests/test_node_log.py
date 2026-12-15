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
import threading

import pytest

from ccmlib import common
from ccmlib.node import Node, TimeoutError

pytestmark = pytest.mark.skipif(common.is_win(), reason='an open file cannot be renamed on Windows')

WAITING = 'INFO  [main] 2026-12-08T23:59:57,033 Gossiper.java:2478 - Waiting for gossip to settle...\n'
SETTLED = 'INFO  [main] 2026-12-08T23:59:59,999 Gossiper.java:2509 - No gossip backlog; proceeding\n'
LISTENING = 'INFO  [main] 2026-12-09T00:00:05,139 - Starting listening for CQL clients\n'
COMPLETE = 'INFO  [main] 2026-12-09T00:00:05,142 CassandraDaemon.java:744 - Startup complete\n'


def _node(log_dir):
    node = Node.__new__(Node)
    node.name = 'node1'
    node.log_directory = lambda: str(log_dir)
    return node


def _append(path, content):
    with open(str(path), 'a') as f:
        f.write(content)


def _roll_over(log, content):
    """What logback does on its daily rollover: rename the log and start a new one"""
    os.rename(str(log), str(log) + '.2026-12-08.0')
    _append(log, content)


def test_watch_log_for_follows_rollover(tmp_path):
    log = tmp_path / 'system.log'
    _append(log, WAITING)

    def append_and_roll_over():
        _append(log, SETTLED)
        _roll_over(log, LISTENING)

    timer = threading.Timer(1.5, append_and_roll_over)
    timer.start()
    try:
        matchings = _node(tmp_path).watch_log_for(['No gossip backlog', 'Starting listening'], timeout=10)
    finally:
        timer.cancel()
    assert [line for line, _ in matchings] == [SETTLED, LISTENING]


def test_watch_log_for_mark_taken_before_rollover(tmp_path):
    log = tmp_path / 'system.log'
    _append(log, WAITING * 10)
    node = _node(tmp_path)
    mark = node.mark_log()
    _roll_over(log, LISTENING)

    line, _ = node.watch_log_for('Starting listening', from_mark=mark, timeout=5)
    assert line == LISTENING


def test_watch_log_for_skips_lines_before_mark(tmp_path):
    log = tmp_path / 'system.log'
    _append(log, LISTENING)
    node = _node(tmp_path)
    mark = node.mark_log()
    _append(log, COMPLETE)

    with pytest.raises(TimeoutError):
        node.watch_log_for('Starting listening', from_mark=mark, timeout=1)
