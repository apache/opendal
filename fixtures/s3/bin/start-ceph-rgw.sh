#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Start a disposable single-node Ceph cluster (one monitor, one OSD) and an RGW
# on port 8080. `quay.io/ceph/ceph` ships the daemons without a demo entrypoint.

set -euo pipefail

fsid=$(cat /proc/sys/kernel/random/uuid)
cat >/etc/ceph/ceph.conf <<EOF
[global]
fsid = $fsid
mon_host = 127.0.0.1
public_addr = 127.0.0.1
osd_pool_default_size = 1
osd_pool_default_min_size = 1
osd_pool_default_pg_num = 8
osd_pool_default_pg_autoscale_mode = off
mon_allow_pool_size_one = true
bluestore_block_size = 10737418240

[client.rgw.opendal]
rgw_frontends = beast port=8080
EOF

keyring=/etc/ceph/ceph.client.admin.keyring
ceph-authtool --create-keyring "$keyring" --gen-key -n client.admin \
  --cap mon 'allow *' --cap osd 'allow *'
ceph-authtool --create-keyring /tmp/mon.keyring --gen-key -n mon. --cap mon 'allow *'
ceph-authtool /tmp/mon.keyring --import-keyring "$keyring"

monmaptool --create --add a 127.0.0.1 --fsid "$fsid" /tmp/monmap
mkdir -p /var/lib/ceph/mon/ceph-a /var/lib/ceph/osd/ceph-0 /var/lib/ceph/radosgw/ceph-rgw.opendal
ceph-mon --mkfs -i a --monmap /tmp/monmap --keyring /tmp/mon.keyring
ceph-mon -i a

osd_uuid=$(cat /proc/sys/kernel/random/uuid)
ceph osd new "$osd_uuid"
ceph auth get-or-create osd.0 mon 'allow profile osd' osd 'allow *' -o /var/lib/ceph/osd/ceph-0/keyring
ceph-osd -i 0 --mkfs --osd-uuid "$osd_uuid"
ceph-osd -i 0

ceph auth get-or-create client.rgw.opendal mon 'allow rw' osd 'allow rwx' \
  -o /var/lib/ceph/radosgw/ceph-rgw.opendal/keyring
radosgw-admin user create --uid=demo --display-name=demo --access-key=demo --secret-key=demo

exec radosgw -f --log-to-stderr -n client.rgw.opendal
