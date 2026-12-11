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


from ccmlib import extension
from ccmlib import common
from ccmlib.cmds.cluster_cmds import ClusterAddCmd, ClusterCreateCmd
from ccmlib.hcd.hcd_cluster import isHcdClusterType


# static initialisation:  register the extension cluster type, add hcd specific options to ClusterCreateCmd and ClusterAddCmd

extension.CLUSTER_TYPES.append(isHcdClusterType)

ClusterCreateCmd.options_list.extend([
    (["--hcd"], {'action': "store_true", 'dest': "hcd", 'help': "Use with -v or --install-dir to indicate that the version being loaded is HCD"}),
    (["--hcd-username"], {'type': "string", 'dest': "hcd_username", 'help': "The username to use to download HCD with", 'default': None}),
    (["--hcd-password"], {'type': "string", 'dest': "hcd_password", 'help': "The password to use to download HCD with", 'default': None}),
    (["--hcd-credentials"], {'type': "string", 'dest': "hcd_credentials_file", 'help': "An ini-style config file containing the hcd_username and hcd_password under a hcd_credentials section. [default to {}/.hcd.ini if it exists]".format(common.get_default_path_display_name()), 'default': None})])

ClusterAddCmd.options_list.append((['--hcd'], {'action': "store_true", 'dest': "hcd_node", 'help': "Add node to HCD Cluster", 'default': False}))
